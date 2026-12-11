"""Small value types shared by the service, the store and the web layer."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict


@dataclass
class StoredChunk:
    seq: int
    length: int
    sha256: str
    received_at: float
    accepted_at: float

    def to_dict(self) -> Dict:
        return {
            "seq": self.seq,
            "length": self.length,
            "sha256": self.sha256,
            "received_at": self.received_at,
            "accepted_at": self.accepted_at,
        }

    @classmethod
    def from_dict(cls, d: Dict) -> "StoredChunk":
        return cls(
            seq=int(d["seq"]),
            length=int(d["length"]),
            sha256=str(d["sha256"]),
            received_at=float(d.get("received_at", 0.0)),
            accepted_at=float(d.get("accepted_at", 0.0)),
        )


@dataclass
class Future:
    """Outcome of one staged chunk, awaited by the HTTP handler."""

    key: str
    seq: int = -1
    state: str = "pending"  # pending | committed | failed
    error: str = ""
    code: int = 0

    def to_dict(self) -> Dict:
        return {"seq": self.seq, "state": self.state, "error": self.error}
