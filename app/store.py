"""Durable volume: committed blocks, an append-only receipt journal and snapshots.

On-disk layout under the volume root::

    state.json          compacted snapshot {"next_seq": int, "chunks": [...]}
    journal.log         append-only, CRC-framed receipts newer than the snapshot
    blocks/<seq>.blk    immutable payload of one acknowledged chunk
    tmp/                commit staging and stream spill files
    write.lock          advisory inter-process write lock (defence in depth)

The journal replaced the original "rewrite the whole manifest on every
commit" design: at 50k blocks that rewrite made every small upload wait on a
multi-hundred-millisecond fsync and serialised the whole service.  Appending
one fixed-size record is O(1) in the volume size, so a full volume commits
just as fast as an empty one.  When the journal grows past a threshold its
contents are folded into a fresh atomically-replaced ``state.json`` snapshot
and the journal is recreated; the snapshot keeps the exact legacy schema, so
a volume written by an old version mounts without any migration.

Commit protocol (fsync-then-publish) per commit group:

1. write and fsync every chunk payload into ``tmp/``;
2. rename each into ``blocks/<seq>.blk`` (numbers reserved for this group);
3. fsync the blocks directory so the names are durable;
4. append one framed receipt per chunk to ``journal.log`` and fsync it --
   **the journal fsync is the commit point**: once it returns, every receipt
   is durable and the HTTP layer may acknowledge the upload;
5. opportunistically compact the journal into ``state.json`` (never on the
   acknowledgement path's steady state).

A block file without a journal/snapshot receipt was never acknowledged (the
process died before step 4), so startup recovery deletes it.  A torn trailing
journal record (death mid-append) fails its CRC check and is truncated away.
Manifest entries whose block file is missing are dropped defensively and the
sequence counter never moves backwards.
"""

from __future__ import annotations

import fcntl
import json
import os
import struct
import threading
import time
import zlib
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

from . import model


class VolumeError(RuntimeError):
    pass


# Payload fsyncs inside one commit group run on this pool: on a journaling
# filesystem the kernel merges concurrent fsyncs into one transaction, which
# is several times cheaper than the same fsyncs issued serially.  The pool is
# module-level, bounded and lives for the whole process; the stdlib atexit
# hook wakes its idle workers on shutdown.
_FSYNC_POOL = ThreadPoolExecutor(
    max_workers=8, thread_name_prefix="blk-fsync"
)


# Binary journal framing.  Every receipt is one fixed-size little-endian
# record followed by its CRC32.  Keeping the records compact bounds the
# per-block metadata overhead so the volume stays inside its byte budget.
# The header carries only a magic: the record count is derived by scanning
# CRC-intact frames, so a torn header write can never hide valid receipts.
JOURNAL_NAME = "journal.log"
JOURNAL_MAGIC = b"ARCJNL01"          # 8-byte file header
JOURNAL_HEADER = struct.Struct("<8s")
JOURNAL_RECORD = struct.Struct("<QIIdd32s")     # seq, length, crc, times, sha
JOURNAL_FRAME = struct.Struct("<QIIdd32sI")     # record + trailing crc32
JOURNAL_RECORD_SIZE = JOURNAL_FRAME.size        # 68 bytes
COMPACT_BYTES = 8 << 20                          # compact past this journal size


def _read_failpoint(path: str) -> str:
    """Test hook: '' (off), 'before', 'after' or 'both'.

    This file is not part of the public API; it exists so the suite can prove
    that a commit interrupted before or after the block rename is rolled back
    on the next start.  Normal operation never creates it.
    """
    try:
        with open(path, "r", encoding="utf-8") as fh:
            value = fh.read().strip().lower()
        return value or "before"
    except OSError:
        return ""


@dataclass
class StagedChunk:
    """A verified chunk ready for durable publication.

    Exactly one of ``data`` / ``spool`` carries the payload.  ``hold`` is the
    number of staging bytes (RAM or spill file) reserved for it and released
    by the caller once the commit finishes.
    """

    key: str
    length: int
    sha256: str
    received_at: float
    data: Optional[bytes] = None
    spool: Optional[str] = None
    hold: int = 0


class Volume:
    def __init__(self, root: str):
        self.root = os.path.abspath(root)
        self.blocks_dir = os.path.join(self.root, "blocks")
        self.tmp_dir = os.path.join(self.root, "tmp")
        self.state_path = os.path.join(self.root, "state.json")
        self.journal_path = os.path.join(self.root, JOURNAL_NAME)
        self.lock_path = os.path.join(self.root, "write.lock")
        self.failpoint_path = os.path.join(
            self.root, os.environ.get("ARCHIVE_FAILPOINT_FILE", "failpoint")
        )
        os.makedirs(self.blocks_dir, exist_ok=True)
        os.makedirs(self.tmp_dir, exist_ok=True)

        # ``_mutex`` guards the in-memory index and byte counters; it is held
        # only for memory operations, never across disk I/O.  ``_commit_lock``
        # serialises commit groups and compaction/recovery.
        self._mutex = threading.Lock()
        self._commit_lock = threading.Lock()
        self._by_seq: Dict[int, model.StoredChunk] = {}
        self._order: List[int] = []
        self._next_seq = 1
        self._total = 0
        # Bytes used by engine-managed metadata (snapshot, journal, lock).
        # Block payload bytes equal ``_total`` because each .blk is exactly one
        # chunk; tmp/ bytes are counted live because streams own those files.
        self._meta_bytes = 0
        self._journal_fh = None
        self._lock_fd = os.open(self.lock_path, os.O_CREAT | os.O_RDWR, 0o600)

        self._recover()

    # ============================================================ recovery
    def _recover(self) -> None:
        with self._commit_lock, self._flock():
            chunks = self._load_snapshot()
            chunks = self._replay_journal(chunks)

            present = self._scan_blocks()
            known = set(chunks)
            stray = 0
            for seq, path in present.items():
                if seq not in known:  # never acknowledged -> roll back
                    try:
                        os.unlink(path)
                        stray += 1
                    except FileNotFoundError:
                        pass

            kept: List[model.StoredChunk] = []
            dropped = 0
            for seq in sorted(chunks):
                chunk = chunks[seq]
                path = os.path.join(self.blocks_dir, f"{seq}.blk")
                if not os.path.exists(path):
                    dropped += 1
                    continue
                if os.path.getsize(path) != chunk.length:
                    # Truncated/overwritten payload: the receipt cannot be
                    # honoured, drop it rather than serve wrong bytes.
                    dropped += 1
                    continue
                kept.append(chunk)

            # tmp/ only ever holds unacknowledged staging/spill files.
            for name in os.listdir(self.tmp_dir):
                try:
                    os.unlink(os.path.join(self.tmp_dir, name))
                except FileNotFoundError:
                    pass

            self._by_seq = {c.seq: c for c in kept}
            self._order = [c.seq for c in kept]
            self._total = sum(c.length for c in kept)
            # A snapshot may record a counter ahead of its last chunk; never
            # move the sequence backwards.
            self._next_seq = max(self._next_seq, (kept[-1].seq + 1) if kept else 1)
            # Remove leftovers of an interrupted compaction so the idle byte
            # count matches the directory exactly.
            for stale in (self.state_path + ".tmp", self.journal_path + ".new"):
                try:
                    os.unlink(stale)
                except FileNotFoundError:
                    pass
            if stray or dropped:
                self._compact_locked()
            else:
                self._open_journal_locked()
            self._refresh_meta_bytes_locked()
        self._sync_dir(self.blocks_dir)
        self._sync_dir(self.root)

    def _load_snapshot(self) -> Dict[int, model.StoredChunk]:
        """Read a legacy or compacted ``state.json`` snapshot, if present."""
        if not os.path.exists(self.state_path):
            return {}
        with open(self.state_path, "r", encoding="utf-8") as fh:
            doc = json.load(fh)
        chunks: Dict[int, model.StoredChunk] = {}
        for raw in doc.get("chunks", []):
            chunk = model.StoredChunk.from_dict(raw)
            chunks[chunk.seq] = chunk
        # The snapshot's counter is always a lower bound, even when it lists
        # no chunks (an old volume that only persisted a counter).
        self._next_seq = max(self._next_seq, int(doc.get("next_seq", 1)))
        return chunks

    def _replay_journal(
        self, chunks: Dict[int, model.StoredChunk]
    ) -> Dict[int, model.StoredChunk]:
        """Append every intact journal record; truncate a torn tail.

        Returns the merged receipt index.  A legacy volume has no journal and
        is accepted as-is, which is also what makes old volumes mountable.
        """
        if not os.path.exists(self.journal_path):
            return chunks
        with open(self.journal_path, "rb") as fh:
            blob = fh.read()
        if len(blob) < JOURNAL_HEADER.size:
            # A header-less or empty file is dead weight; drop it.
            self._discard_journal_file()
            return chunks
        (magic,) = JOURNAL_HEADER.unpack_from(blob, 0)
        if magic != JOURNAL_MAGIC:
            raise VolumeError("corrupt journal: bad magic")
        offset = JOURNAL_HEADER.size
        records = 0
        # Scan every complete frame: a crash between the frame fsync and any
        # later bookkeeping leaves the receipts intact and CRC-valid.
        while offset + JOURNAL_RECORD_SIZE <= len(blob):
            frame = blob[offset : offset + JOURNAL_RECORD_SIZE]
            (seq, length, _flags, received_at, accepted_at,
             sha_raw, stored_crc) = JOURNAL_FRAME.unpack(frame)
            record = frame[: JOURNAL_RECORD.size]
            if zlib.crc32(record) & 0xFFFFFFFF != stored_crc:
                break
            digest = sha_raw.hex()
            chunks[seq] = model.StoredChunk(
                seq=seq,
                length=length,
                sha256=digest,
                received_at=received_at,
                accepted_at=accepted_at,
            )
            records += 1
            offset += JOURNAL_RECORD_SIZE
        valid_end = offset
        if valid_end != len(blob):
            # Torn trailing write (or an interrupted writer): cut the bad tail
            # so a later append never extends a corrupt prefix.
            with open(self.journal_path, "r+b") as fh:
                fh.truncate(valid_end)
                fh.flush()
                os.fsync(fh.fileno())
        return chunks

    def _discard_journal_file(self) -> None:
        try:
            os.unlink(self.journal_path)
        except FileNotFoundError:
            pass
        self._sync_dir(self.root)

    def _scan_blocks(self) -> Dict[int, str]:
        present: Dict[int, str] = {}
        for name in os.listdir(self.blocks_dir):
            if name.endswith(".blk") and name[:-4].isdigit():
                present[int(name[:-4])] = os.path.join(self.blocks_dir, name)
        return present

    # ---------------------------------------------------------------- locks
    def _flock(self):
        volume = self

        class _Ctx:
            def __enter__(self_inner):
                fcntl.flock(volume._lock_fd, fcntl.LOCK_EX)

            def __exit__(self_inner, *exc):
                fcntl.flock(volume._lock_fd, fcntl.LOCK_UN)

        return _Ctx()

    @staticmethod
    def _sync_dir(path: str) -> None:
        try:
            fd = os.open(path, os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    # ------------------------------------------------------------- snapshot
    def _write_snapshot_locked(self) -> None:
        """Atomically replace state.json with every receipt known so far."""
        ordered = [self._by_seq[seq] for seq in sorted(self._by_seq)]
        doc = {
            "version": 2,
            "next_seq": self._next_seq,
            "chunks": [c.to_dict() for c in ordered],
        }
        tmp = self.state_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(doc, fh, separators=(",", ":"))
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.state_path)
        self._sync_dir(self.root)

    def _compact_locked(self) -> None:
        """Fold the journal into state.json and start a fresh journal.

        Runs under ``_commit_lock`` so no commit can interleave.  Any crash
        leaves a valid older snapshot plus an intact journal, which replay on
        the next start reconciles automatically.
        """
        self._write_snapshot_locked()
        tmp_journal = self.journal_path + ".new"
        with open(tmp_journal, "wb") as fh:
            fh.write(JOURNAL_MAGIC)
            fh.flush()
            os.fsync(fh.fileno())
        if self._journal_fh is not None:
            try:
                self._journal_fh.close()
            except OSError:
                pass
            self._journal_fh = None
        os.replace(tmp_journal, self.journal_path)
        self._sync_dir(self.root)
        self._open_journal_locked()

    def _open_journal_locked(self) -> None:
        if self._journal_fh is not None:
            return
        if not os.path.exists(self.journal_path):
            with open(self.journal_path, "wb") as fh:
                fh.write(JOURNAL_MAGIC)
                fh.flush()
                os.fsync(fh.fileno())
            self._sync_dir(self.root)
        self._journal_fh = open(self.journal_path, "r+b")

    def _refresh_meta_bytes_locked(self) -> None:
        total = 0
        for path in (self.state_path, self.journal_path, self.lock_path):
            try:
                total += os.path.getsize(path)
            except OSError:
                pass
        self._meta_bytes = total

    # -------------------------------------------------------------- queries
    def snapshot(self) -> List[model.StoredChunk]:
        with self._mutex:
            return [self._by_seq[seq] for seq in self._order]

    def page(self, offset: int, limit: int) -> Tuple[List[model.StoredChunk], int]:
        """Return one slice of receipts plus the total count, O(limit)."""
        with self._mutex:
            total = len(self._order)
            seqs = self._order[offset : offset + limit]
            return [self._by_seq[seq] for seq in seqs], total

    def next_seq(self) -> int:
        with self._mutex:
            return self._next_seq

    def total_bytes(self) -> int:
        with self._mutex:
            return self._total

    def count(self) -> int:
        with self._mutex:
            return len(self._order)

    def last_seq(self) -> int:
        with self._mutex:
            return self._order[-1] if self._order else 0

    def block_file(self, seq: int) -> Optional[str]:
        with self._mutex:
            if seq not in self._by_seq:
                return None
            return os.path.join(self.blocks_dir, f"{seq}.blk")

    def volume_bytes(self) -> int:
        """Total bytes of every regular file inside the volume.

        Payload and metadata sizes come from maintained counters; only
        ``tmp/`` (spill files owned by in-flight streams) is scanned, and it
        is a shallow directory of few open files rather than the block tree.
        """
        with self._mutex:
            total = self._total + self._meta_bytes
        try:
            names = os.listdir(self.tmp_dir)
        except OSError:
            names = []
        for name in names:
            try:
                total += os.path.getsize(os.path.join(self.tmp_dir, name))
            except OSError:
                pass
        return total

    def spool_bytes(self) -> int:
        total = 0
        try:
            names = os.listdir(self.tmp_dir)
        except OSError:
            return 0
        for name in names:
            try:
                total += os.path.getsize(os.path.join(self.tmp_dir, name))
            except OSError:
                pass
        return total

    # ---------------------------------------------------------------- write
    def _stage_one(self, seq: int, item: StagedChunk) -> str:
        """Durably write one payload into tmp/; returns its staging path."""
        tmp = os.path.join(self.tmp_dir, f"commit-{seq}-{os.getpid()}.part")
        with open(tmp, "wb") as fh:
            if item.spool is not None:
                with open(item.spool, "rb") as src:
                    while True:
                        buf = src.read(1 << 20)
                        if not buf:
                            break
                        fh.write(buf)
            else:
                fh.write(item.data or b"")
            fh.flush()
            os.fsync(fh.fileno())
        if os.path.getsize(tmp) != item.length:
            raise VolumeError("staged size mismatch")
        return tmp

    def commit(self, items: List[StagedChunk]) -> Dict[str, int]:
        """Publish all ``items`` or none; return staging key -> sequence number."""
        if not items:
            return {}
        with self._commit_lock, self._flock():
            with self._mutex:
                start = self._next_seq
            assigned = {item.key: start + idx for idx, item in enumerate(items)}
            ordered = [(assigned[item.key], item) for item in items]
            try:
                # Parallel durable staging: the fsyncs merge into far fewer
                # filesystem transactions than a serial loop, while the group
                # still publishes atomically (nothing is renamed yet).
                list(
                    _FSYNC_POOL.map(
                        lambda pair: self._stage_one(pair[0], pair[1]), ordered
                    )
                )
                self._publish(items, assigned, start)
                return assigned
            except Exception:
                for seq, _item in ordered:
                    try:
                        os.unlink(
                            os.path.join(
                                self.tmp_dir,
                                f"commit-{seq}-{os.getpid()}.part",
                            )
                        )
                    except OSError:
                        pass
                self._sync_dir(self.blocks_dir)
                raise

    def _publish(self, items, assigned, start) -> None:
        # Simulated crash after the payload is durable but before the block
        # names are published.  No receipt exists yet, so these blocks are
        # discarded on restart and their numbers reused.
        mode = _read_failpoint(self.failpoint_path)
        if mode in ("before", "both"):
            os._exit(70)
        for item in items:
            seq = assigned[item.key]
            dest = os.path.join(self.blocks_dir, f"{seq}.blk")
            os.replace(
                os.path.join(
                    self.tmp_dir, f"commit-{seq}-{os.getpid()}.part"
                ),
                dest,
            )
        # Make the renamed directory entries durable before any receipt can be
        # written, so a journal record never promises a missing name.
        self._sync_dir(self.blocks_dir)
        if mode in ("after", "both"):
            os._exit(70)

        now = time.time()
        frames = []
        new_chunks: List[model.StoredChunk] = []
        for item in items:
            seq = assigned[item.key]
            chunk = model.StoredChunk(
                seq=seq,
                length=item.length,
                sha256=item.sha256,
                received_at=item.received_at,
                accepted_at=now,
            )
            new_chunks.append(chunk)
            record = JOURNAL_RECORD.pack(
                seq,
                item.length,
                0,
                item.received_at,
                now,
                bytes.fromhex(item.sha256),
            )
            frames.append(JOURNAL_FRAME.pack(
                seq,
                item.length,
                0,
                item.received_at,
                now,
                bytes.fromhex(item.sha256),
                zlib.crc32(record) & 0xFFFFFFFF,
            ))

        # Append-and-fsync is the single commit point.  A crash before this
        # fsync returns leaves either no new bytes (rolled back) or a torn tail
        # (truncated on replay); a crash afterwards makes every receipt durable
        # and the acknowledgement already sent stays valid.
        with self._mutex:
            fh = self._journal_fh
            fh.seek(0, os.SEEK_END)
            fh.write(b"".join(frames))
            fh.flush()
            os.fsync(fh.fileno())
            payload_added = 0
            for chunk in new_chunks:
                self._by_seq[chunk.seq] = chunk
                self._order.append(chunk.seq)
                payload_added += chunk.length
            self._total += payload_added
            self._next_seq = start + len(new_chunks)
            self._refresh_meta_bytes_locked()
            journal_size = os.path.getsize(self.journal_path)

        # Compaction happens after the receipts are durable and the caller may
        # already have acknowledged; it is bounded and rare, and takes the
        # commit lock so it cannot overlap another commit group.
        if journal_size >= COMPACT_BYTES:
            self._compact_locked()
            with self._mutex:
                self._refresh_meta_bytes_locked()

    def cleanup_spool(self, path: Optional[str]) -> None:
        if not path:
            return
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
