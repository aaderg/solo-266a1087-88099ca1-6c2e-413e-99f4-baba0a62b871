"""Durable volume: committed blocks plus an atomic manifest of receipts.

On-disk layout under the volume root::

    state.json          {"next_seq": int, "chunks": [...]} atomically replaced
    blocks/<seq>.blk    immutable payload of one acknowledged chunk
    tmp/                spill files for streams that exceed the memory budget
    write.lock          advisory inter-process write lock (defence in depth)

Commit protocol for a batch is fsync-then-publish:

1. write and fsync every chunk into ``tmp/``;
2. rename each into ``blocks/<seq>.blk`` (numbers reserved for this batch);
3. atomically replace ``state.json`` -- **this is the commit point**;
4. fsync the blocks directory and the volume root.

A block file that exists without a manifest entry was never acknowledged (the
process died before step 3), so startup recovery deletes it.  Manifest entries
whose file is missing are dropped defensively; the sequence counter never
moves backwards.
"""

from __future__ import annotations

import fcntl
import json
import os
import threading
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from . import model


class VolumeError(RuntimeError):
    pass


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
        self.lock_path = os.path.join(self.root, "write.lock")
        self.failpoint_path = os.path.join(
            self.root, os.environ.get("ARCHIVE_FAILPOINT_FILE", "failpoint")
        )
        os.makedirs(self.blocks_dir, exist_ok=True)
        os.makedirs(self.tmp_dir, exist_ok=True)

        self._mutex = threading.Lock()      # guards the fields below; never I/O
        self._commit_lock = threading.Lock()  # serialises commits/recovery
        self._chunks: List[model.StoredChunk] = []
        self._next_seq = 1
        self._total = 0
        self._lock_fd = os.open(self.lock_path, os.O_CREAT | os.O_RDWR, 0o600)

        self._load()
        self._recover()

    # ------------------------------------------------------------- recovery
    def _load(self) -> None:
        if not os.path.exists(self.state_path):
            return
        with open(self.state_path, "r", encoding="utf-8") as fh:
            doc = json.load(fh)
        chunks = [model.StoredChunk.from_dict(c) for c in doc.get("chunks", [])]
        chunks.sort(key=lambda c: c.seq)
        self._chunks = chunks
        self._next_seq = int(doc.get("next_seq", 1))
        self._total = sum(c.length for c in chunks)

    def _recover(self) -> None:
        with self._commit_lock:
            present = {}
            for name in os.listdir(self.blocks_dir):
                if name.endswith(".blk") and name[:-4].isdigit():
                    present[int(name[:-4])] = os.path.join(self.blocks_dir, name)
            known = {c.seq for c in self._chunks}
            stray = 0
            for seq, path in present.items():
                if seq not in known:  # never acknowledged -> roll back
                    try:
                        os.unlink(path)
                        stray += 1
                    except FileNotFoundError:
                        pass
            kept = [
                c
                for c in self._chunks
                if os.path.exists(os.path.join(self.blocks_dir, f"{c.seq}.blk"))
            ]
            dropped = len(self._chunks) - len(kept)
            for name in os.listdir(self.tmp_dir):
                try:
                    os.unlink(os.path.join(self.tmp_dir, name))
                except FileNotFoundError:
                    pass
            self._chunks = kept
            self._total = sum(c.length for c in kept)
            if kept:
                self._next_seq = max(self._next_seq, kept[-1].seq + 1)
            if stray or dropped:
                self._write_state()
        self._sync_dir(self.blocks_dir)
        self._sync_dir(self.root)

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

    # ---------------------------------------------------------------- state
    def _write_state_locked(self) -> None:
        doc = {
            "next_seq": self._next_seq,
            "chunks": [c.to_dict() for c in self._chunks],
        }
        tmp = self.state_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(doc, fh, separators=(",", ":"))
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.state_path)
        self._sync_dir(self.root)

    def _write_state(self) -> None:
        with self._mutex:
            self._write_state_locked()

    # -------------------------------------------------------------- queries
    def snapshot(self) -> List[model.StoredChunk]:
        with self._mutex:
            return list(self._chunks)

    def next_seq(self) -> int:
        with self._mutex:
            return self._next_seq

    def total_bytes(self) -> int:
        with self._mutex:
            return self._total

    def block_file(self, seq: int) -> Optional[str]:
        with self._mutex:
            for c in self._chunks:
                if c.seq == seq:
                    return os.path.join(self.blocks_dir, f"{c.seq}.blk")
        return None

    def volume_bytes(self) -> int:
        """Bytes of every regular file inside the volume (blocks + manifest + spill)."""
        total = 0
        for base, _dirs, files in os.walk(self.root):
            for name in files:
                try:
                    total += os.path.getsize(os.path.join(base, name))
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
    def commit(self, items: List[StagedChunk]) -> Dict[str, int]:
        """Publish all ``items`` or none; return staging key -> sequence number."""
        if not items:
            return {}
        with self._commit_lock, self._flock():
            with self._mutex:
                start = self._next_seq
            assigned = {item.key: start + idx for idx, item in enumerate(items)}
            written: List[str] = []
            try:
                for item in items:
                    seq = assigned[item.key]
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
                    written.append(tmp)

                self._publish(items, assigned, start)
                return assigned
            except Exception:
                for path in written:
                    try:
                        os.unlink(path)
                    except OSError:
                        pass
                self._sync_dir(self.blocks_dir)
                raise

    def _publish(self, items, assigned, start) -> None:
        # Simulated crash after the payload is durable but before the manifest
        # replace.  The manifest is authoritative: these blocks were never
        # acknowledged, so they are discarded on restart, their numbers reused.
        mode = _read_failpoint(self.failpoint_path)
        if mode in ("before", "both"):
            os._exit(70)
        renamed = []
        for item in items:
            seq = assigned[item.key]
            dest = os.path.join(self.blocks_dir, f"{seq}.blk")
            os.replace(os.path.join(self.tmp_dir, f"commit-{seq}-{os.getpid()}.part"), dest)
            renamed.append(dest)
        if mode in ("after", "both"):
            os._exit(70)
        new_chunks = [
            model.StoredChunk(
                seq=assigned[item.key],
                length=item.length,
                sha256=item.sha256,
                received_at=item.received_at,
                accepted_at=time.time(),
            )
            for item in items
        ]
        with self._mutex:
            self._chunks.extend(new_chunks)
            self._total += sum(c.length for c in new_chunks)
            self._next_seq = start + len(new_chunks)
            self._write_state_locked()  # commit point
        self._sync_dir(self.blocks_dir)

    def cleanup_spool(self, path: Optional[str]) -> None:
        if not path:
            return
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
