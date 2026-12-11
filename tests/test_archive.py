"""Concurrency, hotfix, budget and recovery tests (stdlib unittest)."""

from __future__ import annotations

import hashlib
import json
import os
import signal
import threading
import time
import unittest
import urllib.error
import urllib.request

from tests.harness import RawUpload, digest, get_json, payload, post_json, put_bytes
from tests.support import Env, wait_for


class ArchiveTestCase(unittest.TestCase):
    server_kwargs: dict = {}
    hotfix = False

    def setUp(self):
        self.env = Env(self.__class__.__name__)
        self.server = self.env.server(**self.server_kwargs).start()
        self.host, self.port = "127.0.0.1", self.server.port

    def tearDown(self):
        try:
            self.server.stop()
        finally:
            self.env.cleanup()

    # helpers ------------------------------------------------------------
    def get(self, path):
        return get_json(self.host, self.port, path)

    def post(self, path, body):
        return post_json(self.host, self.port, path, body)

    def put(self, data, label="t", **kw):
        return put_bytes(self.host, self.port, data, label, **kw)

    def status(self):
        return self.server.status()

    def enable_hotfix(self):
        code, body = self.post("/api/hotfix", {"enabled": True})
        self.assertEqual(code, 200, body)
        return body

    def read_chunk(self, seq):
        with urllib.request.urlopen(f"http://{self.host}:{self.port}/api/chunks/{seq}") as r:
            return r.read()

    def slow_upload(self, data, label, sent=0):
        up = RawUpload(self.host, self.port, len(data), digest(data), label)
        up.data = data
        if sent:
            up.send_some(data, sent)
        return up


class ProtocolTests(ArchiveTestCase):
    def test_roundtrip_by_sequence(self):
        data = payload(12345, 1)
        code, body = self.put(data, "roundtrip")
        self.assertEqual(code, 201)
        seq = body["seq"]
        self.assertEqual(self.read_chunk(seq), data)
        listing = self.get("/api/chunks")
        self.assertEqual(listing["total"], 1)
        self.assertEqual(listing["chunks"][0]["sha256"], digest(data))

    def _chunked_put(self, data, declared=None, sha=None, cut=997):
        """Browser-style streaming fetch: Transfer-Encoding chunked, no length."""
        import http.client

        declared = len(data) if declared is None else declared
        conn = http.client.HTTPConnection(self.host, self.port, timeout=15)
        conn.putrequest("PUT", "/api/chunks")
        conn.putheader("X-Chunk-Length", str(declared))
        conn.putheader("X-Chunk-SHA256", sha or digest(data))
        conn.putheader("X-Request-Label", "chunked")
        conn.putheader("Transfer-Encoding", "chunked")
        conn.endheaders()
        for off in range(0, len(data), cut):
            part = data[off : off + cut]
            conn.send(b"%x\r\n" % len(part) + part + b"\r\n")
        conn.send(b"0\r\n\r\n")
        resp = conn.getresponse()
        body = resp.read()
        conn.close()
        try:
            return resp.status, json.loads(body)
        except ValueError:
            return resp.status, {}

    def test_chunked_body_from_browser_style_fetch(self):
        data = payload(9001, 90)
        code, body = self._chunked_put(data)
        self.assertEqual(code, 201, body)
        self.assertEqual(self.read_chunk(body["seq"]), data)

    def test_chunked_length_and_digest_mismatch_take_no_number(self):
        data = payload(4000, 91)
        self.assertEqual(self._chunked_put(data, sha="0" * 64)[0], 422)
        self.assertEqual(self._chunked_put(data, declared=5000)[0], 422)
        self.assertEqual(self._chunked_put(data, declared=3000)[0], 422)
        st = self.status()
        self.assertEqual(st["stored"]["count"], 0)
        self.assertEqual(st["stored"]["next_seq"], 1)
        self.assertTrue(st["idle"])

    def test_length_mismatch_rejected_without_number(self):
        # A body shorter than the declared length: 400 at the probe or 422 at
        # verification; either way nothing is stored.
        data = payload(5000, 2)
        up = RawUpload(self.host, self.port, len(data), digest(data), "short")
        up.sock.sendall(
            (f"PUT /api/chunks HTTP/1.1\r\nHost: x\r\n"
             f"X-Chunk-Length: {len(data) + 1000}\r\nX-Chunk-SHA256: {digest(data)}\r\n"
             f"X-Request-Label: short\r\nContent-Length: {len(data)}\r\n\r\n").encode()
        )
        up.sock.sendall(data)
        up.close()
        code, body = self.put(data[:1000], "wronglen", declared=5000)
        self.assertEqual(code, 400)
        st = self.status()
        self.assertEqual(st["stored"]["count"], 0)
        self.assertEqual(st["stored"]["next_seq"], 1)

    def test_digest_mismatch_rejected_without_number(self):
        data = payload(5000, 3)
        code, body = self.put(data, "baddigest", sha="0" * 64)
        self.assertEqual(code, 422)
        self.assertIn("sha256", body["error"])
        st = self.status()
        self.assertEqual(st["stored"]["count"], 0)
        self.assertEqual(st["stored"]["next_seq"], 1)

    def test_zero_length_chunk(self):
        code, body = self.put(b"", "empty")
        self.assertEqual(code, 201)
        self.assertEqual(self.read_chunk(body["seq"]), b"")

    def test_unknown_sequence_404(self):
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            self.read_chunk(999)
        self.assertEqual(ctx.exception.code, 404)

    def test_selfcheck_consumes_no_number(self):
        self.put(payload(1000, 4), "base")
        before = self.status()["stored"]["last_seq"]
        for _ in range(3):
            code, body = self.post("/api/diagnose/selfcheck", {})
            self.assertEqual(code, 200)
            self.assertFalse(body["number_consumed"])
        after = self.status()
        self.assertEqual(after["stored"]["last_seq"], before)
        self.assertEqual(after["staging"]["memory_bytes"], 0)
        self.assertTrue(after["idle"])


class LegacyBatchTests(ArchiveTestCase):
    server_kwargs = {"slots": 2}
    hotfix = False

    def test_slow_stream_blocks_batch_and_fast_peer(self):
        slow_data = payload(400_000, 10)
        slow = self.slow_upload(slow_data, "slow", sent=50_000)
        wait_for(lambda: self.status()["streams"], message="slow admitted")

        fast_data = payload(8_000, 11)
        fast = self.slow_upload(fast_data, "fast")
        fast.send(fast_data)
        with self.assertRaises(TimeoutError):
            fast.response(timeout=0.8)

        st = self.status()
        self.assertEqual(st["slots"]["used"], 2)
        batch = st["batches"][0]
        self.assertEqual(len(batch["blocked_slow"]), 1)
        self.assertEqual(len(batch["waiting_fast"]), 1)
        slow_view = batch["blocked_slow"][0]
        self.assertEqual(slow_view["label"], "slow")
        self.assertEqual(slow_view["declared_total"], len(slow_data))
        self.assertGreaterEqual(slow_view["stall_ms"], 300)

        # Completing the slow stream releases the whole batch.
        slow.send(slow_data[50_000:])
        self.assertEqual(slow.response(timeout=10)[0], 201)
        self.assertEqual(fast.response(timeout=10)[0], 201)
        st = self.status()
        self.assertTrue(st["idle"])
        self.assertEqual(st["stored"]["count"], 2)

    def test_full_slots_queue_new_uploads(self):
        holds = []
        data = payload(100_000, 20)
        for i in range(2):
            holds.append(self.slow_upload(data, f"hold{i}", sent=100))
        wait_for(lambda: self.status()["slots"]["used"] == 2, message="slots full")

        queued = self.slow_upload(payload(2_000, 21), "queued")
        wait_for(lambda: self.status()["slots"]["queued"] == 1, message="queue entry")
        time.sleep(0.35)
        q = self.status()["queued"][0]
        self.assertEqual(q["label"], "queued")
        self.assertGreater(q["wait_ms"], 250)

        # Draining a slot admits the queued request.
        holds[0].close()
        wait_for(
            lambda: any(s["label"] == "queued" for s in self.status()["streams"]),
            message="queued admitted",
        )
        holds[1].close()

    def test_disconnect_releases_slot_without_number(self):
        data = payload(200_000, 30)
        up = self.slow_upload(data, "drop", sent=10_000)
        wait_for(lambda: self.status()["streams"], message="admitted")
        up.close()
        wait_for(lambda: self.status()["idle"], message="clean after disconnect")
        st = self.status()
        self.assertEqual(st["stored"]["count"], 0)
        self.assertEqual(st["staging"]["memory_bytes"], 0)


class HotfixTests(ArchiveTestCase):
    server_kwargs = {"slots": 2}

    def test_hotfix_releases_blocked_fast_without_pid_change_or_drop(self):
        pid = self.status()["pid"]
        slow_data = payload(300_000, 40)
        slow = self.slow_upload(slow_data, "slow", sent=40_000)
        wait_for(lambda: self.status()["streams"], message="slow admitted")
        fast_data = payload(6_000, 41)
        fast = self.slow_upload(fast_data, "fast")
        fast.send(fast_data)
        with self.assertRaises(TimeoutError):
            fast.response(timeout=0.8)

        t0 = time.time()
        self.enable_hotfix()
        code, body = fast.response(timeout=5)
        self.assertEqual(code, 201)
        self.assertLess(time.time() - t0, 2.0)
        self.assertEqual(body["pid"], pid)
        # Slow stream is untouched and its received count preserved.
        view = [s for s in self.status()["streams"] if s["label"] == "slow"][0]
        self.assertEqual(view["received"], 40_000)

        slow.send(slow_data[40_000:])
        code, body = slow.response(timeout=10)
        self.assertEqual(code, 201)
        self.assertEqual(self.status()["pid"], pid)
        st = self.status()
        self.assertTrue(st["idle"])
        self.assertEqual(st["stored"]["count"], 2)

    def test_disable_refused_while_streams_in_flight(self):
        self.enable_hotfix()
        slow = self.slow_upload(payload(100_000, 42), "slow", sent=1000)
        wait_for(lambda: self.status()["streams"], message="admitted")
        code, body = self.post("/api/hotfix", {"enabled": False})
        self.assertEqual(code, 409)
        slow.close()
        wait_for(lambda: self.status()["idle"], message="drained")
        code, body = self.post("/api/hotfix", {"enabled": False})
        self.assertEqual(code, 200)
        self.assertFalse(body["hotfix_enabled"])

    def test_bad_block_discarded_no_number(self):
        self.enable_hotfix()
        data = payload(10_000, 43)
        code, body = self.put(data, "bad", sha="1" * 64)
        self.assertEqual(code, 422)
        st = self.status()
        self.assertEqual(st["stored"]["count"], 0)
        self.assertTrue(st["idle"])

    def test_disable_then_slow_reproduces_blocking(self):
        self.enable_hotfix()
        self.post("/api/hotfix", {"enabled": False})
        slow_data = payload(100_000, 44)
        slow = self.slow_upload(slow_data, "slow", sent=1000)
        wait_for(lambda: self.status()["streams"], message="admitted")
        fast_data = payload(3_000, 45)
        fast = self.slow_upload(fast_data, "fast")
        fast.send(fast_data)
        with self.assertRaises(TimeoutError):
            fast.response(timeout=0.8)
        slow.send(slow_data[1000:])
        self.assertEqual(slow.response(timeout=10)[0], 201)
        self.assertEqual(fast.response(timeout=10)[0], 201)


class BudgetTests(ArchiveTestCase):
    server_kwargs = {"slots": 4, "staging_limit": 500_000}

    def test_memory_limit_honoured_with_spill_and_fast_path(self):
        self.enable_hotfix()
        n, size = 6, 300_000
        slows = []
        for i in range(n):
            d = payload(size, 60 + i)
            up = self.slow_upload(d, f"s{i}")
            slows.append(up)
        for part in range(1, 7):
            for up in slows:
                up.send_some(up.data, part * 50_000)
            time.sleep(0.01)
        st = self.status()
        self.assertLessEqual(st["staging"]["memory_bytes"], 500_000)
        self.assertLessEqual(st["staging"]["peak_memory_bytes"], 500_000)
        self.assertGreater(st["staging"]["spill_bytes"], 0)

        results = []

        def fast(i):
            d = payload(150_000, 100 + i)
            results.append(self.put(d, f"f{i}"))

        threads = [threading.Thread(target=fast, args=(i,)) for i in range(10)]
        t0 = time.time()
        for t in threads:
            t.start()
        for t in threads:
            t.join(20)
        elapsed = time.time() - t0
        self.assertEqual(sum(1 for r in results if r[0] == 201), 10, results)
        self.assertLess(elapsed, 5.0)

        for up in slows:
            up.send(up.data[300_000:])
        for up in slows:
            self.assertEqual(up.response(timeout=15)[0], 201)

        st = self.status()
        self.assertTrue(st["idle"])
        self.assertEqual(st["staging"]["memory_bytes"], 0)
        self.assertEqual(st["staging"]["spill_bytes"], 0)
        self.assertEqual(st["stored"]["count"], 16)
        # The exact peak depends on read timing (how many stageable streams
        # were in RAM at once); the invariant is simply that it never exceeded
        # the configured ceiling.
        self.assertLessEqual(st["staging"]["peak_memory_bytes"], 500_000)

    def test_lowering_limit_spills_immediately(self):
        self.enable_hotfix()
        ups = [self.slow_upload(payload(200_000, 70 + i), f"s{i}", sent=100_000) for i in range(3)]
        wait_for(lambda: self.status()["staging"]["memory_bytes"] >= 300_000, message="staged")
        code, body = self.post("/api/staging", {"limit": 100_000})
        self.assertEqual(code, 200)
        st = self.status()
        self.assertEqual(st["staging"]["memory_bytes"], 100_000)
        self.assertEqual(st["staging"]["spill_bytes"], 200_000)
        for up in ups:
            up.close()
        wait_for(lambda: self.status()["idle"], message="drained")


class FormatFuzzTests(ArchiveTestCase):
    server_kwargs = {"slots": 4, "staging_limit": 2_000_000}

    def test_parallel_mixed_uploads_with_side_disconnects(self):
        self.enable_hotfix()
        ok, failed = [], []

        def good(i):
            d = payload(50_000 + i * 997, 200 + i)
            res = self.put(d, f"g{i}")
            (ok if res[0] == 201 else failed).append((i, res))

        def bad(i):
            d = payload(10_000, 300 + i)
            res = self.put(d, f"b{i}", sha="f" * 64)
            if res[0] == 422:
                ok.append((i, res))
            else:
                failed.append((i, res))

        def dropped(i):
            d = payload(400_000, 400 + i)
            up = self.slow_upload(d, f"d{i}", sent=5000)
            time.sleep(0.1)
            up.close()

        threads = []
        for i in range(12):
            threads.append(threading.Thread(target=good, args=(i,)))
            threads.append(threading.Thread(target=bad, args=(i,)))
        threads.append(threading.Thread(target=dropped, args=(0,)))
        threads.append(threading.Thread(target=dropped, args=(1,)))
        for t in threads:
            t.start()
        for t in threads:
            t.join(30)
        self.assertFalse(failed, failed)
        wait_for(lambda: self.status()["idle"], timeout=10, message="quiescent")

        st = self.status()
        self.assertEqual(st["stored"]["count"], 12)
        seqs = sorted(c["seq"] for c in self.get("/api/chunks")["chunks"])
        self.assertEqual(seqs, list(range(1, 13)))
        self.assertLessEqual(st["volume_bytes"], 1.1 * st["stored"]["payload_bytes"] + 1_048_576)


class PersistenceTests(ArchiveTestCase):
    def test_restart_keeps_receipted_blocks_and_continues_sequence(self):
        saved = {}
        for i in range(5):
            d = payload(3000 + i, 500 + i)
            code, body = self.put(d, f"p{i}")
            self.assertEqual(code, 201)
            saved[body["seq"]] = (d, body["sha256"])
        pid = self.status()["pid"]

        # Kill with an in-flight partial stream; it was never receipted.
        slow = self.slow_upload(payload(100_000, 600), "inflight", sent=20_000)
        wait_for(lambda: self.status()["streams"], message="stream visible")
        self.server.kill()
        slow.close()

        self.server = self.env.server(port=self.port).start()
        self.assertNotEqual(self.server.status()["pid"], pid)
        st = self.status()
        self.assertEqual(st["stored"]["count"], 5)
        self.assertEqual(st["stored"]["last_seq"], 5)
        self.assertEqual(st["staging"]["memory_bytes"], 0)
        self.assertTrue(st["idle"])
        for seq, (data, sha) in saved.items():
            self.assertEqual(self.read_chunk(seq), data)
        code, body = self.put(payload(100, 700), "after")
        self.assertEqual((code, body["seq"]), (201, 6))

    def test_crash_mid_commit_discards_unmanifested_blocks(self):
        good = payload(2000, 710)
        self.assertEqual(self.put(good, "good")[0], 201)
        slow_data = payload(300_000, 711)
        slow = self.slow_upload(slow_data, "slow", sent=1000)
        wait_for(lambda: self.status()["streams"], message="stream visible")
        fast_data = payload(5000, 712)
        fast = self.slow_upload(fast_data, "fast")
        fast.send(fast_data)
        time.sleep(0.2)

        open(os.path.join(self.env.volume, "failpoint"), "w").write("after")
        slow.send(slow_data[1000:])
        wait_for(lambda: self.server.proc.poll() is not None, message="injected crash")
        slow.close()
        fast.close()
        os.unlink(os.path.join(self.env.volume, "failpoint"))

        # Stray unmanifested blocks from the dead commit are on disk.
        blocks = os.listdir(os.path.join(self.env.volume, "blocks"))
        self.assertIn("1.blk", blocks)
        self.assertGreater(len(blocks), 1)

        self.server = self.env.server(port=self.port).start()
        st = self.status()
        self.assertEqual(st["stored"]["count"], 1)
        self.assertEqual(st["stored"]["last_seq"], 1)
        self.assertEqual(self.read_chunk(1), good)
        self.assertEqual(os.listdir(os.path.join(self.env.volume, "tmp")), [])
        code, body = self.put(payload(50, 713), "next")
        self.assertEqual((code, body["seq"]), (201, 2))


if __name__ == "__main__":
    unittest.main()
