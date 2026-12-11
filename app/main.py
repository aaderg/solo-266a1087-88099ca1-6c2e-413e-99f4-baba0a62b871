"""Process entry point: build the service and serve HTTP."""

from __future__ import annotations

import argparse
import os
import signal
import sys
import threading

from .core import ArchiveService
from .http import make_server

DEFAULT_VOLUME = "/data/archive"


def build_service(
    volume: str, slots: int, staging_limit: int
) -> ArchiveService:
    return ArchiveService(volume, slots=slots, staging_limit=staging_limit)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Streaming chunk archive with online hotfix")
    parser.add_argument("--host", default=os.environ.get("ARCHIVE_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("ARCHIVE_PORT", "8080")))
    parser.add_argument(
        "--volume", default=os.environ.get("ARCHIVE_VOLUME", DEFAULT_VOLUME)
    )
    parser.add_argument(
        "--slots", type=int, default=int(os.environ.get("ARCHIVE_SLOTS", "4"))
    )
    parser.add_argument(
        "--staging-limit",
        type=int,
        default=int(os.environ.get("ARCHIVE_STAGING_LIMIT", str(8 * 1024 * 1024))),
    )
    args = parser.parse_args(argv)

    service = build_service(args.volume, args.slots, args.staging_limit)
    server = make_server(args.host, args.port, service)

    def _shutdown(signum, frame):
        service.stop()
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    print(
        f"archive pid={os.getpid()} host={args.host} port={args.port} "
        f"volume={os.path.abspath(args.volume)} slots={args.slots} "
        f"staging_limit={args.staging_limit}",
        flush=True,
    )
    try:
        server.serve_forever(poll_interval=0.2)
    finally:
        server.server_close()
        service.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
