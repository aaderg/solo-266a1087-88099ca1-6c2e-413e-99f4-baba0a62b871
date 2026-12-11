"""Upload admission, legacy batch commits and the online hotfix.

Two modes share one process and one persistent volume.

*Legacy (default)* -- a connection takes one of a fixed number of write slots
and joins the current batch.  The batch publishes all of its chunks at once,
and only after every member has finished.  A slow stream that stops sending
therefore holds back every fast chunk in the same batch: those requests stay
open without a receipt.  Once every slot is taken, new connections wait in a
FIFO queue.

*Hotfix* -- switched on without restarting and without dropping a stream.  A
verified chunk is published on its own as soon as it is complete, so fast
requests stuck behind a slow batch land on the volume and receive a sequence
number immediately.  Slow streams keep their sockets and buffered bytes; when
they finally finish and verify they are appended behind the fast chunks.
Disconnects and digest/length mismatches are discarded and never take a
number.

Received-but-uncommitted payload lives in RAM up to a configurable global
budget; anything beyond it is spilled to ``tmp/`` inside the volume.  A set of
slow streams larger than the budget therefore neither blocks a fast writer
nor makes a legitimate upload fail, and the in-RAM staging number never
exceeds the configured limit.
"""

from __future__ import annotations

import collections
import hashlib
import os
import queue
import select
import socket
import threading
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from . import model
from .store import StagedChunk, Volume

READ_CHUNK = 256 * 1024


class UploadRejected(Exception):
    def __init__(self, code: int, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass
class CommitJob:
    """One commit request (a hotfix chunk or a whole legacy batch).

    The worker may merge several pending jobs into a single volume commit so
    concurrent writers share one fsync barrier instead of queuing behind it.
    """

    streams: List["Stream"]
    batch_id: int


@dataclass
class Stream:
    id: int
    label: str
    declared_total: int
    sha_expected: str
    started_at: float
    last_activity: float
    state: str = "queued"  # queued|streaming|waiting|ready|done|rejected|aborted|failed
    received: int = 0
    batch_id: int = 0
    slot: bool = False
    queue_since: float = 0.0
    ready_at: float = 0.0
    terminal_at: float = 0.0
    mem_bytes: int = 0
    spool_bytes: int = 0
    spool_path: Optional[str] = None
    spool_fh: object = None
    buffer: List[bytes] = field(default_factory=list)
    hasher: "hashlib._Hash" = field(default_factory=hashlib.sha256)
    error: str = ""
    seq: int = -1
    probe: bool = False
    future: model.Future = field(default_factory=lambda: model.Future(key=""))

    @staticmethod
    def terminal_state(state: str) -> bool:
        return state in ("done", "rejected", "aborted", "failed")

    def is_terminal(self) -> bool:
        return Stream.terminal_state(self.state)


@dataclass
class Batch:
    id: int
    created_at: float
    state: str = "open"  # open | committing | closed
    members: List[Stream] = field(default_factory=list)


class ArchiveService:
    def __init__(self, volume_root: str, slots: int = 4, staging_limit: int = 8 << 20):
        self.volume = Volume(volume_root)
        self.lock = threading.RLock()
        self.cv = threading.Condition(self.lock)
        self.slot_capacity = max(1, slots)
        self.staging_limit = max(1, staging_limit)
        self.staging_mem = 0
        self.staging_disk = 0
        self.peak_staging_mem = 0
        self.slots_used = 0
        self.hotfix_enabled = False

        self._next_stream_id = 1
        self._next_batch_id = 1
        self._streams: Dict[int, Stream] = {}
        self._queued: "collections.OrderedDict[int, Stream]" = collections.OrderedDict()
        self._batch: Optional[Batch] = None
        self._batches: Dict[int, Batch] = {}
        self._committing = 0
        self._stopping = False

        # A single commit worker drains this queue.  Payload copying, fsyncs
        # and journal appends happen off the bookkeeping lock, and jobs that
        # arrive while a group is being assembled share one volume commit, so
        # the per-receipt cost stays O(1) even on a full volume.
        self._commit_queue: "queue.Queue[CommitJob]" = queue.Queue()
        self._commit_worker = threading.Thread(
            target=self._commit_loop, name="volume-commit", daemon=True
        )
        self._commit_worker.start()

    # ============================================================== intake
    def create_stream(
        self,
        label: str,
        declared_total: int,
        sha_expected: str,
    ) -> Stream:
        if declared_total < 0:
            raise UploadRejected(400, "declared length must be non-negative")
        if not _looks_like_sha256(sha_expected):
            raise UploadRejected(400, "sha256 must be 64 hexadecimal characters")
        now = time.time()
        with self.cv:
            sid = self._next_stream_id
            self._next_stream_id += 1
            stream = Stream(
                id=sid,
                label=label or f"req-{sid}",
                declared_total=declared_total,
                sha_expected=sha_expected.lower(),
                started_at=now,
                last_activity=now,
                state="queued",
                queue_since=now,
            )
            stream.future.key = str(sid)
            self._streams[sid] = stream
            self._queued[sid] = stream
            self._admit_locked()
            self.cv.notify_all()
            return stream

    def open_stream(
        self,
        label: str,
        declared_total: int,
        sha_expected: str,
        peer: Optional[socket.socket] = None,
        cancel: Optional[threading.Event] = None,
    ) -> Stream:
        stream = self.create_stream(label, declared_total, sha_expected)
        self.wait_admitted(stream, peer, cancel)
        return stream

    def wait_admitted(
        self,
        stream: Stream,
        peer: Optional[socket.socket] = None,
        cancel: Optional[threading.Event] = None,
    ) -> None:
        """Block until the stream owns a legacy slot (or hotfix admits it)."""
        while True:
            with self.cv:
                if stream.is_terminal():
                    raise UploadRejected(499, stream.error or "stream finished")
                if stream.state != "queued":
                    # Admitted concurrently with a detected disconnect: give
                    # the slot back and tell the caller the client is gone.
                    if cancel is not None and cancel.is_set():
                        self.abort_locked(stream, "client disconnected before upload")
                        raise UploadRejected(499, "client disconnected before upload")
                    return
                if self._stopping:
                    raise UploadRejected(503, "service stopping")
                if cancel is not None and cancel.is_set():
                    self.abort_locked(stream, "client disconnected while queued")
                    raise UploadRejected(499, "client disconnected while queued")
                self.cv.wait(0.05)
            if peer is not None and _peer_gone(peer):
                with self.cv:
                    self.abort_locked(stream, "client disconnected while queued")
                raise UploadRejected(499, "client disconnected while queued")

    def probe_stream(
        self, label: str, declared_total: int, sha_expected: str
    ) -> Stream:
        """A stream that skips admission (read-only diagnostics)."""
        with self.cv:
            sid = self._next_stream_id
            self._next_stream_id += 1
            now = time.time()
            stream = Stream(
                id=sid,
                label=label,
                declared_total=declared_total,
                sha_expected=sha_expected.lower(),
                started_at=now,
                last_activity=now,
                state="streaming",
                probe=True,
            )
            stream.future.key = str(sid)
            self._streams[sid] = stream
            return stream

    def _admit_locked(self) -> None:
        while self._queued and not self._stopping:
            if self.hotfix_enabled:
                sid, stream = next(iter(self._queued.items()))
                self._queued.pop(sid)
                self._admit_one_locked(stream, take_slot=False)
                continue
            if self.slots_used >= self.slot_capacity:
                break
            sid, stream = next(iter(self._queued.items()))
            self._queued.pop(sid)
            self.slots_used += 1
            self._admit_one_locked(stream, take_slot=True)
        self.cv.notify_all()

    def _admit_one_locked(self, stream: Stream, take_slot: bool) -> None:
        stream.state = "streaming"
        stream.queue_since = 0.0
        stream.slot = take_slot
        if not self.hotfix_enabled:
            if self._batch is None or self._batch.state != "open":
                batch = Batch(id=self._next_batch_id, created_at=time.time())
                self._next_batch_id += 1
                self._batch = batch
                self._batches[batch.id] = batch
            stream.batch_id = self._batch.id
            self._batch.members.append(stream)

    # ============================================================= receive
    def feed(self, stream: Stream, data: bytes) -> None:
        n = len(data)
        if n == 0:
            return
        with self.cv:
            if stream.is_terminal():
                return
            stream.received += n
            stream.last_activity = time.time()
            stream.hasher.update(data)
            # Once a stream has spilled it stays spilled; the memory ceiling
            # applies to new bytes, and only to streams still fully in RAM.
            if stream.spool_path is None and self.staging_mem + n <= self.staging_limit:
                stream.buffer.append(data)
                stream.mem_bytes += n
                self.staging_mem += n
                if self.staging_mem > self.peak_staging_mem:
                    self.peak_staging_mem = self.staging_mem
                return
            if stream.spool_path is None:
                self._spill_locked(stream)
            # Append through a per-stream handle.  Reopening and fsyncing on
            # every socket read would serialise all writers behind this lock;
            # the commit path fsyncs the completed spill before publishing.
            if stream.spool_fh is None:
                stream.spool_fh = open(stream.spool_path, "ab")
            stream.spool_fh.write(data)
            stream.spool_bytes += n
            self.staging_disk += n
            if self.staging_mem > self.peak_staging_mem:
                self.peak_staging_mem = self.staging_mem
            self.cv.notify_all()

    def _maybe_reaccount_peak_locked(self) -> None:
        if self.staging_mem > self.peak_staging_mem:
            self.peak_staging_mem = self.staging_mem

    def _spill_locked(self, stream: Stream) -> None:
        """Move this stream's buffered bytes to a volume spill file."""
        path = os.path.join(self.volume.tmp_dir, f"stream-{stream.id}-{os.getpid()}.spill")
        with open(path, "wb") as fh:
            for block in stream.buffer:
                fh.write(block)
            fh.flush()
            os.fsync(fh.fileno())
        freed = stream.mem_bytes
        stream.buffer.clear()
        stream.mem_bytes = 0
        stream.spool_path = path
        stream.spool_bytes = freed
        self.staging_mem -= freed
        self.staging_disk += freed
        self.cv.notify_all()

    # ============================================================== finish
    def finish(self, stream: Stream) -> model.Future:
        """Wait for the commit that carries ``stream`` and return its future."""
        with self.cv:
            if stream.is_terminal():
                return stream.future
            if stream.received != stream.declared_total:
                self._reject_locked(stream, "length mismatch", 422)
                return stream.future
            digest = stream.hasher.hexdigest()
            if digest != stream.sha_expected:
                self._reject_locked(stream, "sha256 mismatch", 422)
                return stream.future
            stream.last_activity = time.time()
            if self.hotfix_enabled:
                # Publish this chunk on its own; the worker holds no lock while
                # it copies/fsyncs the payload.
                stream.state = "ready"
                stream.ready_at = time.time()
                self._committing += 1
                self._dispatch_commit_locked([stream])
            else:
                stream.state = "waiting"
                stream.ready_at = time.time()
                batch = self._batches.get(stream.batch_id)
                if batch is not None:
                    self._maybe_commit_batch_locked(batch)
            # Wait for whichever commit covers us, then return.  A mode switch
            # to hotfix is observed here so an already-waiting chunk is not
            # left behind a slow batch.
            promoted = False
            while not stream.is_terminal():
                if (
                    not promoted
                    and self.hotfix_enabled
                    and stream.state == "waiting"
                ):
                    stream.state = "ready"
                    stream.ready_at = time.time()
                    self._committing += 1
                    self._dispatch_commit_locked([stream])
                    promoted = True
                self.cv.wait(0.1)
            return stream.future

    # ------------------------------------------------------------- batches
    def _maybe_commit_batch_locked(self, batch: Batch) -> None:
        if batch.state != "open" or self.hotfix_enabled:
            return
        active = [m for m in batch.members if not m.is_terminal()]
        if not active:
            self._close_batch_locked(batch, wake=True)
            return
        if all(m.state == "waiting" for m in active):
            batch.state = "committing"
            self._committing += 1
            self._dispatch_commit_locked(list(active))

    def _dispatch_commit_locked(self, streams: List[Stream]) -> None:
        # Snapshot the members under the lock and hand the job to the commit
        # worker.  No disk I/O happens here, so neither diagnostics nor other
        # uploads wait on a payload copy or an fsync.
        batch_id = streams[0].batch_id
        job = CommitJob(streams=list(streams), batch_id=batch_id)
        self._commit_queue.put(job)

    # The longest a commit worker waits to fold an immediately following job
    # into the same fsync group.  Small enough to stay inside the receipt
    # latency budget, large enough to let a burst of hotfix chunks share one
    # journal fsync.  The wait is cut short as soon as the queue drains, so a
    # lone request on an idle system only pays the idle-drain interval.
    GROUP_WAIT = float(os.environ.get("ARCHIVE_GROUP_WAIT", "0.006"))
    GROUP_IDLE = float(os.environ.get("ARCHIVE_GROUP_IDLE", "0.0005"))
    GROUP_MAX = int(os.environ.get("ARCHIVE_GROUP_MAX", "128"))

    def _commit_loop(self) -> None:
        while True:
            job = self._commit_queue.get()
            if job is None:
                return
            jobs = [job]
            # Group commit with a short coalescing window.  The first job is
            # already available; keep collecting until the window elapses, the
            # group cap is reached, or no further job is queued at an idle
            # check.  A burst therefore shares a single journal fsync while an
            # idle system adds at most GROUP_IDLE of latency to a lone request.
            deadline = time.monotonic() + self.GROUP_WAIT
            while len(jobs) < self.GROUP_MAX:
                timeout = min(
                    self.GROUP_IDLE, max(0.0, deadline - time.monotonic())
                )
                try:
                    extra = self._commit_queue.get(timeout=timeout)
                except queue.Empty:
                    if time.monotonic() >= deadline:
                        break
                    # Queue momentarily empty: another upload may be about to
                    # finish, keep waiting until the window elapses.
                    continue
                if extra is None:
                    return
                jobs.append(extra)
            self._run_commit_group(jobs)

    def _run_commit_group(self, jobs: List[CommitJob]) -> None:
        # Drop streams that were aborted/rejected after their job was queued;
        # their staging was already released and they must not take a number.
        live: List[Stream] = []
        seen = set()
        for job in jobs:
            for stream in job.streams:
                if not stream.is_terminal() and id(stream) not in seen:
                    seen.add(id(stream))
                    live.append(stream)

        items = []
        pending: List[Stream] = []
        for stream in live:
            item = self._staged_item(stream)
            if item is None:  # went terminal while the group was assembled
                continue
            items.append(item)
            pending.append(stream)
        try:
            seqs = self.volume.commit(items) if items else {}
        except Exception as exc:
            with self.cv:
                for stream in pending:
                    self._mark_failed_locked(stream, f"commit failed: {exc}")
                self._settle_jobs_locked(jobs)
                self.cv.notify_all()
            return

        with self.cv:
            for stream in pending:
                self._mark_done_locked(stream, seqs[str(stream.id)])
            self._settle_jobs_locked(jobs)
            self.cv.notify_all()

    def _settle_jobs_locked(self, jobs: List[CommitJob]) -> None:
        batch_ids = set()
        for job in jobs:
            self._committing -= 1
            batch_ids.add(job.batch_id)
        for batch_id in batch_ids:
            self._close_batch_if_done_locked(batch_id)
        self._sweep_pending_locked()

    def _close_batch_if_done_locked(self, batch_id: int) -> None:
        batch = self._batches.get(batch_id)
        if batch is not None and all(m.is_terminal() for m in batch.members):
            self._close_batch_locked(batch, wake=True)

    def _sweep_pending_locked(self) -> None:
        """Re-examine batches after hotfix was switched off while idle.

        A batch can be left with members in ``ready`` (verified but never
        committed because hotfix was on) once the mode flips back; no new
        ``finish`` will arrive to trigger its commit, so do it here.
        """
        for batch in list(self._batches.values()):
            if batch.state != "open" or self.hotfix_enabled:
                continue
            active = [m for m in batch.members if not m.is_terminal()]
            if active and all(m.state == "waiting" for m in active):
                self._maybe_commit_batch_locked(batch)

    def _mark_done_locked(self, stream: Stream, seq: int) -> None:
        stream.seq = seq
        stream.state = "done"
        stream.terminal_at = time.time()
        stream.future.seq = seq
        stream.future.state = "committed"
        self._release_staging_locked(stream)
        self._streams.pop(stream.id, None)
        self._free_slot_locked(stream)
        self.cv.notify_all()

    def _mark_failed_locked(self, stream: Stream, message: str) -> None:
        stream.state = "failed"
        stream.error = message
        stream.terminal_at = time.time()
        stream.future.state = "failed"
        stream.future.error = message
        self._release_staging_locked(stream)
        self._streams.pop(stream.id, None)
        self._free_slot_locked(stream)
        self.cv.notify_all()

    def _staged_item(self, stream: Stream) -> Optional[StagedChunk]:
        # Recheck under the lock: a disconnect can land while the worker is
        # walking the group, after which the staging is already released.
        with self.cv:
            if stream.is_terminal():
                return None
            spool_path = stream.spool_path
            if spool_path is not None:
                spool_bytes = stream.spool_bytes
            else:
                data = b"".join(stream.buffer)
                mem_bytes = stream.mem_bytes
        if spool_path is not None:
            # Seal outside the service lock: fsyncing a large spill here would
            # otherwise stall every feed() and status() caller.
            self._seal_spill(stream)
            return StagedChunk(
                key=str(stream.id),
                length=stream.received,
                sha256=stream.sha_expected,
                received_at=stream.started_at,
                spool=spool_path,
                hold=spool_bytes,
            )
        return StagedChunk(
            key=str(stream.id),
            length=stream.received,
            sha256=stream.sha_expected,
            received_at=stream.started_at,
            data=data,
            hold=mem_bytes,
        )

    def _seal_spill(self, stream: Stream) -> None:
        """Flush and fsync a spilled stream's handle before it is read.

        Runs on the commit worker without the service lock, so claim the
        handle atomically first: an abort racing with us closes whatever it
        finds and never touches a handle we already own (and vice versa).
        """
        with self.cv:
            fh = stream.spool_fh
            stream.spool_fh = None
        if fh is None:
            return
        try:
            fh.flush()
            os.fsync(fh.fileno())
        finally:
            try:
                fh.close()
            except OSError:
                pass

    def _release_staging_locked(self, stream: Stream) -> None:
        spool = stream.spool_path
        fh = stream.spool_fh
        stream.spool_fh = None
        if fh is not None:
            try:
                fh.close()
            except OSError:
                pass
        stream.buffer.clear()
        stream.spool_path = None
        self.staging_mem -= stream.mem_bytes
        self.staging_disk -= stream.spool_bytes
        stream.mem_bytes = 0
        stream.spool_bytes = 0
        if spool:
            try:
                os.unlink(spool)
            except FileNotFoundError:
                pass

    def _free_slot_locked(self, stream: Stream) -> None:
        if stream.slot:
            stream.slot = False
            self.slots_used = max(0, self.slots_used - 1)
        self._admit_locked()

    def _close_batch_locked(self, batch: Batch, wake: bool = False) -> None:
        if batch.state == "closed":
            return
        batch.state = "closed"
        if self._batch is batch:
            self._batch = None
        self._batches.pop(batch.id, None)
        if wake:
            self.cv.notify_all()

    # ------------------------------------------------------------ rejection
    def _reject_locked(self, stream: Stream, message: str, code: int = 422) -> None:
        stream.state = "rejected"
        stream.error = message
        stream.terminal_at = time.time()
        stream.future.state = "failed"
        stream.future.error = message
        stream.future.code = code
        self._release_staging_locked(stream)
        self._queued.pop(stream.id, None)
        self._streams.pop(stream.id, None)
        if not stream.probe:
            batch = self._batches.get(stream.batch_id)
            if batch is not None:
                self._maybe_commit_batch_locked(batch)
                self._close_batch_if_done_locked(batch.id)
        # Freeing the slot may admit a queued request into a fresh batch; do it
        # only after batch bookkeeping so the old batch's members are settled.
        self._free_slot_locked(stream)
        self.cv.notify_all()

    def reject(self, stream: Stream, code: int, message: str) -> None:
        with self.cv:
            self._reject_locked(stream, message, code)

    def abort_locked(self, stream: Stream, message: str = "client disconnected") -> None:
        if stream.is_terminal():
            return
        stream.state = "aborted"
        stream.error = message
        stream.terminal_at = time.time()
        stream.future.state = "failed"
        stream.future.error = message
        stream.future.code = 499
        self._release_staging_locked(stream)
        self._queued.pop(stream.id, None)
        self._streams.pop(stream.id, None)
        batch = self._batches.get(stream.batch_id)
        if batch is not None:
            self._maybe_commit_batch_locked(batch)
            self._close_batch_if_done_locked(batch.id)
        self._free_slot_locked(stream)
        self.cv.notify_all()

    def abort(self, stream: Stream, message: str = "client disconnected") -> None:
        with self.cv:
            self.abort_locked(stream, message)

    # ============================================================== hotfix
    def enable_hotfix(self) -> bool:
        with self.cv:
            if self.hotfix_enabled:
                return False
            self.hotfix_enabled = True
            self._admit_locked()  # queued requests are admitted without a slot
            self.cv.notify_all()
            return True

    def disable_hotfix(self) -> None:
        with self.cv:
            if not self.hotfix_enabled:
                return
            if self._in_flight_locked() or self._committing:
                raise UploadRejected(409, "hotfix cannot be turned off while streams are in flight")
            self.hotfix_enabled = False
            self._sweep_pending_locked()
            self.cv.notify_all()

    def _in_flight_locked(self) -> bool:
        return (
            self.slots_used > 0
            or bool(self._queued)
            or self.staging_mem > 0
            or self.staging_disk > 0
            or self._committing > 0
        )

    def set_staging_limit(self, limit: int) -> None:
        if limit < 1:
            raise UploadRejected(400, "staging limit must be positive")
        with self.cv:
            self.staging_limit = limit
            # Bring current memory usage under the new ceiling immediately.
            for stream in sorted(
                list(self._streams.values()), key=lambda s: s.mem_bytes, reverse=True
            ):
                if self.staging_mem <= limit:
                    break
                if stream.mem_bytes and not stream.is_terminal():
                    self._spill_locked(stream)
            # Peak is reported per configured ceiling so an operator lowering
            # the limit is not shown a stale historical peak above it.
            self.peak_staging_mem = self.staging_mem
            self.cv.notify_all()

    # ============================================================== status
    def status(self) -> Dict:
        now = time.time()
        with self.lock:
            active_streams = [
                s for s in sorted(self._streams.values(), key=lambda x: x.id)
                if s.state != "queued"
            ]
            streams = [self._stream_view_locked(s, now) for s in active_streams]
            queued = [
                self._stream_view_locked(s, now)
                for s in sorted(self._queued.values(), key=lambda x: x.id)
            ]
            batches = [
                self._batch_view_locked(b, now)
                for b in sorted(self._batches.values(), key=lambda b: b.id)
            ]
            # O(1) counters: the volume maintains the index in memory, so a
            # diagnostic on a 50k-block volume costs the same as on an empty
            # one and never blocks behind a commit's disk I/O.
            stored_count = self.volume.count()
            stored_payload = self.volume.total_bytes()
            stored_last = self.volume.last_seq()
            stored_next = self.volume.next_seq()
            info = {
                "pid": os.getpid(),
                "hotfix_enabled": self.hotfix_enabled,
                "slots": {
                    "used": self.slots_used,
                    "capacity": self.slot_capacity,
                    "queued": len(self._queued),
                },
                "staging": {
                    "limit": self.staging_limit,
                    "memory_bytes": max(0, self.staging_mem),
                    "spill_bytes": max(0, self.staging_disk),
                    "peak_memory_bytes": self.peak_staging_mem,
                },
                "streams": streams,
                "queued": queued,
                "batches": batches,
                "committing": self._committing,
                "stored": {
                    "count": stored_count,
                    "payload_bytes": stored_payload,
                    "last_seq": stored_last,
                    "next_seq": stored_next,
                },
            }
        # The only filesystem probe is a shallow scan of tmp/; block bytes and
        # metadata come from maintained counters, so this stays cheap no matter
        # how many blocks the volume holds.
        info["volume_bytes"] = self.volume.volume_bytes()
        info["stored"]["volume_bytes"] = info["volume_bytes"]
        info["idle"] = (
            not info["streams"]
            and not info["queued"]
            and info["staging"]["memory_bytes"] == 0
            and info["staging"]["spill_bytes"] == 0
            and info["committing"] == 0
        )
        return info

    def _stream_view_locked(self, s: Stream, now: float) -> Dict:
        if s.state == "queued":
            wait_ms = int((now - s.queue_since) * 1000)
        elif s.state == "waiting":
            wait_ms = int((now - s.ready_at) * 1000) if s.ready_at else 0
        else:
            wait_ms = 0
        stall_ms = 0 if s.is_terminal() else int((now - s.last_activity) * 1000)
        return {
            "id": s.id,
            "label": s.label,
            "state": s.state,
            "batch_id": s.batch_id,
            "slot": s.slot,
            "received": s.received,
            "declared_total": s.declared_total,
            "stall_ms": max(0, stall_ms),
            "wait_ms": max(0, wait_ms),
            "mem_bytes": s.mem_bytes,
            "spill_bytes": s.spool_bytes,
            "seq": s.seq,
            "error": s.error,
        }

    def _batch_view_locked(self, batch: Batch, now: float) -> Dict:
        blocked_slow = []
        waiting_fast = []
        for m in batch.members:
            if m.is_terminal():
                continue
            if m.state == "streaming" and m.received < m.declared_total:
                blocked_slow.append(
                    {
                        "id": m.id,
                        "label": m.label,
                        "received": m.received,
                        "declared_total": m.declared_total,
                        "stall_ms": max(0, int((now - m.last_activity) * 1000)),
                    }
                )
            elif m.state == "waiting":
                waiting_fast.append(
                    {
                        "id": m.id,
                        "label": m.label,
                        "wait_ms": max(0, int((now - m.ready_at) * 1000)) if m.ready_at else 0,
                        "length": m.declared_total,
                    }
                )
        return {
            "id": batch.id,
            "state": batch.state,
            "size": len(batch.members),
            "blocked_slow": blocked_slow,
            "waiting_fast": waiting_fast,
        }

    def stop(self) -> None:
        with self.cv:
            self._stopping = True
            for stream in list(self._streams.values()):
                self.abort_locked(stream, "service stopping")
            self.cv.notify_all()
        # Wake the commit worker so a daemon process shutting down does not
        # leave it parked on queue.get(); queued jobs only reference streams
        # that were just aborted and are filtered out by the group builder.
        self._commit_queue.put(None)

    @property
    def stopping(self) -> bool:
        with self.lock:
            return self._stopping


def _looks_like_sha256(value: str) -> bool:
    if not value or len(value) != 64:
        return False
    try:
        int(value, 16)
    except ValueError:
        return False
    return True


def _peer_gone(sock: socket.socket) -> bool:
    """True if the peer closed without consuming the queued upload."""
    try:
        readable, _, _ = select.select([sock], [], [], 0)
        if not readable:
            return False
        data = sock.recv(1, socket.MSG_PEEK)
        if data == b"":
            return True
        # Readable data means the client is still connected and streaming into
        # the kernel buffer; leave it for the real body reader.
        return False
    except (OSError, ValueError):
        return True
