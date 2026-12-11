"""Raw-socket client helpers for exercising streaming behaviour precisely."""

from __future__ import annotations

import hashlib
import json
import socket
import time
import urllib.request


class RawUpload:
    """One streaming PUT over a raw socket, controllable byte by byte."""

    def __init__(self, host, port, total, digest, label, declared=None):
        self.sock = socket.create_connection((host, port), timeout=30)
        self.total = total
        self.digest = digest
        self.label = label
        self.declared = total if declared is None else declared
        self.sent = 0
        head = (
            f"PUT /api/chunks HTTP/1.1\r\n"
            f"Host: {host}:{port}\r\n"
            f"X-Chunk-Length: {self.declared}\r\n"
            f"X-Chunk-SHA256: {digest}\r\n"
            f"X-Request-Label: {label}\r\n"
            f"Content-Length: {self.declared}\r\n"
            f"\r\n"
        )
        self.sock.sendall(head.encode())

    def send(self, data: bytes):
        self.sock.sendall(data)
        self.sent += len(data)

    def send_some(self, payload: bytes, upto: int):
        chunk = payload[self.sent:upto]
        if chunk:
            self.send(chunk)

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass

    def response(self, timeout=30):
        self.sock.settimeout(timeout)
        buf = b""
        while b"\r\n\r\n" not in buf:
            piece = self.sock.recv(65536)
            if not piece:
                raise RuntimeError("connection closed before response")
            buf += piece
        head, rest = buf.split(b"\r\n\r\n", 1)
        lines = head.decode().split("\r\n")
        status = int(lines[0].split()[1])
        headers = {}
        for line in lines[1:]:
            k, _, v = line.partition(":")
            headers[k.strip().lower()] = v.strip()
        need = int(headers.get("content-length", "0"))
        while len(rest) < need:
            piece = self.sock.recv(65536)
            if not piece:
                break
            rest += piece
        return status, json.loads(rest or b"{}")


def payload(total, seed=0):
    out = bytearray()
    counter = seed
    while len(out) < total:
        counter += 1
        out.extend(hashlib.sha256(str(counter).encode()).digest() * 8)
    return bytes(out[:total])


def digest(data):
    return hashlib.sha256(data).hexdigest()


def get_json(host, port, path):
    with urllib.request.urlopen(f"http://{host}:{port}{path}", timeout=10) as r:
        return json.loads(r.read())


def post_json(host, port, path, payload):
    req = urllib.request.Request(
        f"http://{host}:{port}{path}",
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def put_bytes(host, port, data, label="x", declared=None, sha=None):
    import http.client

    c = http.client.HTTPConnection(host, port, timeout=30)
    c.request(
        "PUT",
        "/api/chunks",
        body=data,
        headers={
            "X-Chunk-Length": str(len(data) if declared is None else declared),
            "X-Chunk-SHA256": sha or digest(data),
            "X-Request-Label": label,
        },
    )
    r = c.getresponse()
    try:
        body = json.loads(r.read())
    except Exception:
        body = {}
    c.close()
    return r.status, body
