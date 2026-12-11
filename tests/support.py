"""End-to-end tests: boot a real server process against a temp volume."""

from __future__ import annotations

import hashlib
import http.client
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from tests.harness import RawUpload, digest, get_json, payload, post_json, put_bytes


class Server:
    def __init__(self, volume, port, slots=4, staging_limit=8 << 20, log=None):
        self.volume = volume
        self.port = port
        self.slots = slots
        self.staging_limit = staging_limit
        self.log_path = log or os.path.join(volume + "-srv.log")
        self.proc = None

    def start(self):
        self._log = open(self.log_path, "w")
        self.proc = subprocess.Popen(
            [
                sys.executable, "-m", "app.main",
                "--port", str(self.port),
                "--volume", self.volume,
                "--slots", str(self.slots),
                "--staging-limit", str(self.staging_limit),
            ],
            cwd=ROOT,
            stdout=self._log,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
        )
        deadline = time.time() + 10
        while time.time() < deadline:
            try:
                get_json("127.0.0.1", self.port, "/api/health")
                return self
            except OSError:
                time.sleep(0.05)
        raise RuntimeError("server failed to start: " + open(self.log_path).read())

    def status(self):
        return get_json("127.0.0.1", self.port, "/api/status")

    def kill(self):
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGKILL)
            self.proc.wait(timeout=10)
        self.close_log()

    def close_log(self):
        log = getattr(self, "_log", None)
        if log and not log.closed:
            log.close()

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.kill()
            finally:
                self.close_log()


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def wait_for(predicate, timeout=5.0, interval=0.02, message="condition"):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(interval)
    raise AssertionError(f"timed out waiting for {message}")


class Env:
    def __init__(self, name):
        self.name = name
        self.root = tempfile.mkdtemp(prefix=f"archive-{name}-")
        self.volume = os.path.join(self.root, "vol")

    def server(self, **kw):
        return Server(self.volume, kw.pop("port", free_port()), **kw)

    def cleanup(self):
        shutil.rmtree(self.root, ignore_errors=True)
