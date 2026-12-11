"""HTTP front end: chunk upload protocol, read-back, diagnostics and the UI.

Upload protocol (one chunk per request)::

    PUT /api/chunks
    X-Chunk-Length: <total bytes>
    X-Chunk-SHA256: <lowercase hex digest of the full chunk>
    X-Request-Label: <optional display label>

    <raw bytes, streamed>

Success is ``201`` with ``{"seq": N, ...}``.  Rejections are ``400`` (bad
headers), ``422`` (length or digest mismatch) and ``499`` (client went away);
none of them consume a sequence number.

Read-back: ``GET /api/chunks/<seq>`` streams the original bytes and checks the
digest before finishing so truncation is detectable.
"""

from __future__ import annotations

import hashlib
import json
import os
import socket
import threading
import traceback
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Dict, Optional
from urllib.parse import parse_qs, urlparse

from . import __version__
from .core import ArchiveService, READ_CHUNK, Stream, UploadRejected, _peer_gone

STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")


def _in_thread(fn, *args):
    """Run ``fn`` on a helper thread and hand back its future-ish handle."""
    pool = getattr(_in_thread, "_pool", None)
    if pool is None:
        pool = ThreadPoolExecutor(
            max_workers=64, thread_name_prefix="admit"
        )
        _in_thread._pool = pool
    return pool.submit(fn, *args)


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "ChunkArchive/" + __version__
    service: ArchiveService  # set on the subclass created by make_server()

    # ------------------------------------------------------------ plumbing
    def log_message(self, fmt: str, *args) -> None:  # quieter default
        if os.environ.get("ARCHIVE_HTTP_LOG"):
            super().log_message(fmt, *args)

    def _send_json(self, code: int, payload: Dict, extra_headers: Optional[Dict[str, str]] = None) -> None:
        body = json.dumps(payload, separators=(",", ":")).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        for key, value in (extra_headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def _send_error_json(self, code: int, message: str) -> None:
        self._send_json(code, {"error": message}, {"X-Chunk-Rejected": "1"})

    def connection_gone(self) -> bool:
        """True when the peer closed while we were waiting to be admitted."""
        return _peer_gone(self.connection)

    def _read_exact(self, n: int) -> Optional[bytes]:
        buf = bytearray()
        while len(buf) < n:
            piece = self.rfile.read1(min(n - len(buf), READ_CHUNK))
            if not piece:
                return bytes(buf) if buf else None
            buf.extend(piece)
        return bytes(buf)

    # ------------------------------------------------------------- routes
    def do_GET(self) -> None:
        try:
            url = urlparse(self.path)
            if url.path in ("/", "/index.html"):
                return self._serve_static("index.html", "text/html; charset=utf-8")
            if url.path == "/app.js":
                return self._serve_static("app.js", "application/javascript; charset=utf-8")
            if url.path == "/style.css":
                return self._serve_static("style.css", "text/css; charset=utf-8")
            if url.path == "/api/status":
                return self._send_json(200, self.service.status())
            if url.path == "/api/health":
                return self._send_json(200, {"ok": True, "pid": os.getpid()})
            if url.path.startswith("/api/chunks/"):
                rest = url.path[len("/api/chunks/"):]
                if rest.isdigit():
                    return self._read_back(int(rest))
                return self._send_error_json(400, "chunk id must be an integer")
            if url.path == "/api/chunks":
                return self._list_chunks(url)
            return self._send_error_json(404, "not found")
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True

    def do_HEAD(self) -> None:
        self.do_GET()

    def do_PUT(self) -> None:
        if urlparse(self.path).path != "/api/chunks":
            return self._send_error_json(404, "not found")
        try:
            return self._handle_upload()
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True

    def do_POST(self) -> None:
        try:
            url = urlparse(self.path)
            if url.path == "/api/hotfix":
                return self._handle_hotfix_post()
            if url.path == "/api/staging":
                return self._handle_staging_post()
            if url.path == "/api/diagnose/selfcheck":
                # Mutating on paper only: it submits a deliberately invalid
                # digest through the verify path and reports that no sequence
                # number moved.  It touches no in-flight stream and no block.
                return self._handle_selfcheck()
            return self._send_error_json(404, "not found")
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True

    def do_DELETE(self) -> None:
        self._send_error_json(405, "method not allowed")

    # -------------------------------------------------------------- static
    def _serve_static(self, name: str, ctype: str) -> None:
        path = os.path.join(STATIC_DIR, name)
        try:
            with open(path, "rb") as fh:
                body = fh.read()
        except OSError:
            return self._send_error_json(404, "not found")
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    # -------------------------------------------------------------- upload
    def _handle_upload(self) -> None:
        length_header = self.headers.get("X-Chunk-Length")
        digest_header = self.headers.get("X-Chunk-SHA256", "")
        label = self.headers.get("X-Request-Label", "")
        if length_header is None:
            return self._send_error_json(400, "missing X-Chunk-Length")
        try:
            declared = int(length_header)
        except ValueError:
            return self._send_error_json(400, "X-Chunk-Length must be an integer")
        if declared < 0:
            return self._send_error_json(400, "X-Chunk-Length must be non-negative")
        if len(digest_header) != 64:
            return self._send_error_json(400, "X-Chunk-SHA256 must be 64 hex characters")
        content_length = self.headers.get("Content-Length")
        chunked = (self.headers.get("Transfer-Encoding") or "").lower() == "chunked"
        if content_length is not None:
            try:
                clen = int(content_length)
            except ValueError:
                self.close_connection = True
                return self._send_error_json(400, "Content-Length must be an integer")
            if clen != declared:
                # The body on the wire would desynchronise the connection; the
                # declared length wins and the socket is closed after the 400.
                self.close_connection = True
                return self._send_error_json(
                    400, "Content-Length disagrees with X-Chunk-Length"
                )
        elif not chunked:
            self.close_connection = True
            return self._send_error_json(
                411,
                "send Content-Length equal to X-Chunk-Length, or use chunked encoding",
            )

        inner = None
        queue_future = None
        cancel = threading.Event()

        def abort_queue() -> None:
            """Signal the queued admission thread that the client vanished.

            The thread re-checks the flag under the service lock, including in
            the window between ``_admit_locked`` granting a slot and the
            handler noticing the disconnect, so no slot and no batch membership
            is leaked.
            """
            cancel.set()

        try:
            queue_future = _in_thread(
                self.service.open_stream,
                label, declared, digest_header, self.connection, cancel,
            )
            # Event-driven wait: hotfix admission completes the future within
            # a millisecond, so return as soon as it is done instead of
            # sleeping a flat 50 ms per upload.  The short timeout only bounds
            # how often a vanished peer is noticed while queued in legacy mode.
            while True:
                try:
                    inner = queue_future.result(timeout=0.02)
                    break
                except TimeoutError:
                    if self.connection_gone():
                        abort_queue()
                        self.close_connection = True
                        queue_future.exception(timeout=5)
                        return
        except UploadRejected as exc:
            code = exc.code
            self.close_connection = self.close_connection or code in (499, 503)
            return self._send_error_json(code, exc.message)
        except (BrokenPipeError, ConnectionResetError, socket.timeout):
            self.close_connection = True
            return

        ok = False
        try:
            ok = self._pump(inner, declared, chunked)
            if not ok:
                return
            future = self.service.finish(inner)
            if future.state != "committed":
                code = future.code or 422
                return self._send_error_json(code, future.error or "rejected")
            chunk = self.service.volume.block_file(future.seq)
            if chunk is None:
                return self._send_error_json(500, "committed chunk missing")
            self._send_json(
                201,
                {
                    "seq": future.seq,
                    "length": declared,
                    "sha256": digest_header.lower(),
                    "pid": os.getpid(),
                },
                {"Location": f"/api/chunks/{future.seq}"},
            )
        except (BrokenPipeError, ConnectionResetError, socket.timeout):
            self.service.abort(inner, "client disconnected")
            self.close_connection = True
        except Exception as exc:  # pragma: no cover - defensive
            self.service.abort(inner, f"handler error: {exc}")
            traceback.print_exc()
            try:
                self._send_error_json(500, "internal error")
            except OSError:
                self.close_connection = True
        finally:
            if not ok:
                self.service.abort(inner, "upload incomplete")
            # Some bodies (chunked framing, early close) leave bytes queued;
            # never try to parse a second request on such a connection.
            if self.close_connection or not ok:
                self.close_connection = True

    def _pump(self, stream: Stream, declared: int, chunked: bool = False) -> bool:
        """Read exactly ``declared`` payload bytes, feeding them to the stream.

        Both ``Content-Length`` bodies and HTTP/1.1 chunked bodies (what a
        browser produces for a streaming ``fetch``) are supported.  Returns
        False if the client closed early; the caller aborts the stream.  Never
        buffers the whole chunk in the handler.
        """
        if chunked:
            return self._pump_chunked(stream, declared)
        remaining = declared
        while remaining > 0:
            # read1() returns as soon as any bytes arrive, so the diagnostics
            # see a slow stream's progress in real time instead of waiting for
            # a full 256 KiB buffer.
            piece = self.rfile.read1(min(remaining, READ_CHUNK))
            if not piece:
                return False
            self.service.feed(stream, piece)
            remaining -= len(piece)
        return True

    def _read_line(self, limit: int = 8192) -> Optional[bytes]:
        line = self.rfile.readline(limit)
        if not line:
            return None
        return line.rstrip(b"\r\n")

    def _pump_chunked(self, stream: Stream, declared: int) -> bool:
        """Decode a chunked request body, feeding exactly ``declared`` bytes.

        Extra payload past ``declared`` is read and dropped so the connection
        framing stays intact, but never reaches the hasher; ``finish`` then
        reports the length mismatch.  A body shorter than ``declared`` ends the
        stream early and returns False.
        """
        received = 0
        overlong = False
        while True:
            line = self._read_line()
            if line is None:
                return False
            if b";" in line:  # chunk extensions
                line = line.split(b";", 1)[0]
            try:
                size = int(line.strip(), 16)
            except ValueError:
                return False
            if size == 0:
                # Consume trailers up to the blank line.  The body is complete
                # even if it is shorter than declared; finish() reports that as
                # a clean length mismatch rather than a dropped connection.
                while True:
                    trailer = self._read_line()
                    if trailer in (None, b""):
                        break
                if overlong:
                    # More payload than the declared length: reject explicitly
                    # instead of surfacing a confusing digest mismatch.
                    self.service.reject(stream, 422, "length mismatch")
                return True
            while size > 0:
                piece = self.rfile.read1(min(size, READ_CHUNK))
                if not piece:
                    return False
                size -= len(piece)
                if received < declared:
                    take = min(len(piece), declared - received)
                    self.service.feed(stream, piece[:take])
                    received += take
                else:
                    overlong = True
            # Each chunk's data is followed by CRLF; discard it before the next
            # size line.  EOF here means the client vanished mid-body.
            if self._read_line() is None:
                return False

    # ------------------------------------------------------------ read-back
    def _read_back(self, seq: int) -> None:
        path = self.service.volume.block_file(seq)
        if path is None:
            return self._send_error_json(404, "no chunk with that sequence number")
        try:
            size = os.path.getsize(path)
            fh = open(path, "rb")
        except OSError:
            return self._send_error_json(404, "chunk file missing")
        with fh:
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(size))
            self.send_header("X-Chunk-Seq", str(seq))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            sent = 0
            while True:
                block = fh.read(1 << 20)
                if not block:
                    break
                self.wfile.write(block)
                sent += len(block)
            if sent != size:
                self.close_connection = True

    def _list_chunks(self, url) -> None:
        qs = parse_qs(url.query)
        try:
            offset = int(qs.get("offset", ["0"])[0])
            limit = min(500, max(1, int(qs.get("limit", ["100"])[0])))
        except ValueError:
            return self._send_error_json(400, "offset/limit must be integers")
        if offset < 0:
            return self._send_error_json(400, "offset must be non-negative")
        # Paginated inside the volume: a listing on a full volume never copies
        # the whole 50k-entry index.
        page, total = self.service.volume.page(offset, limit)
        return self._send_json(
            200,
            {
                "total": total,
                "offset": offset,
                "chunks": [c.to_dict() for c in page],
            },
        )

    # ------------------------------------------------------------- hotfix
    def _handle_hotfix_post(self) -> None:
        length = int(self.headers.get("Content-Length") or 0)
        body = self._read_exact(length) if length else b""
        try:
            payload = json.loads(body or b"{}")
        except json.JSONDecodeError:
            return self._send_error_json(400, "body must be JSON")
        wanted = payload.get("enabled")
        try:
            if wanted is True:
                changed = self.service.enable_hotfix()
                return self._send_json(
                    200, {"pid": os.getpid(), "hotfix_enabled": True, "changed": changed}
                )
            if wanted is False:
                self.service.disable_hotfix()
                return self._send_json(200, {"pid": os.getpid(), "hotfix_enabled": False})
            return self._send_error_json(400, "expected {\"enabled\": true|false}")
        except UploadRejected as exc:
            return self._send_error_json(exc.code, exc.message)

    def _handle_staging_post(self) -> None:
        length = int(self.headers.get("Content-Length") or 0)
        body = self._read_exact(length) if length else b""
        try:
            payload = json.loads(body or b"{}")
            limit = int(payload.get("limit"))
        except (json.JSONDecodeError, TypeError, ValueError):
            return self._send_error_json(400, "expected {\"limit\": <positive integer>}")
        try:
            self.service.set_staging_limit(limit)
        except UploadRejected as exc:
            return self._send_error_json(exc.code, exc.message)
        return self._send_json(
            200,
            {
                "pid": os.getpid(),
                "staging_limit": self.service.staging_limit,
                "staging_memory": self.service.staging_mem,
            },
        )

    def _handle_selfcheck(self) -> None:
        """Diagnostic: a digest-invalid chunk must not consume a sequence number.

        Runs the same verify path as a real upload but skips slot admission and
        batch membership, so it never perturbs a paused batch.  It never
        touches the volume: ``finish`` rejects before any commit is attempted.
        """
        before = self.service.status()
        seq_before = before["stored"]["last_seq"]
        body = b"selfcheck-" + os.urandom(16)
        # Deliberately wrong digest: the hash of the payload with every nibble
        # flipped, so it cannot accidentally match.
        bad = format(
            int.from_bytes(hashlib.sha256(body).digest(), "big")
            ^ int.from_bytes(b"\xff" * 32, "big"),
            "064x",
        )
        stream = self.service.probe_stream("selfcheck", len(body), bad)
        self.service.feed(stream, body)
        future = self.service.finish(stream)
        after = self.service.status()
        return self._send_json(
            200,
            {
                "rejected": future.state != "committed",
                "error": future.error,
                "seq_before": seq_before,
                "seq_after": after["stored"]["last_seq"],
                "number_consumed": after["stored"]["last_seq"] != seq_before,
            },
        )


class _Server(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 256

    def __init__(self, addr, handler_cls, service: ArchiveService):
        self.service = service
        super().__init__(addr, handler_cls)


def make_server(host: str, port: int, service: ArchiveService) -> ThreadingHTTPServer:
    handler = type("BoundHandler", (Handler,), {"service": service})
    return _Server((host, port), handler, service)
