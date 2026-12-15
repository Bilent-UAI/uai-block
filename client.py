"""Minimal client for the UAI-BLOCK broker.

An endpoint is either "unix:/path/to.sock" (Linux) or "tcp:127.0.0.1:PORT".
The broker writes the endpoint it actually bound to `<socket_path>.endpoint`.
"""
from __future__ import annotations

import json
import secrets
import socket
import time


def make_request(
    resource: str = "protected_test_file",
    operation: str = "read",
    nonce: str | None = None,
    timestamp: int | None = None,
) -> dict:
    """Build a well-formed request. `nonce` defaults to a fresh random one."""
    return {
        "resource": resource,
        "operation": operation,
        "nonce": nonce if nonce is not None else secrets.token_hex(16),
        "timestamp": timestamp if timestamp is not None else int(time.time()),
    }


def _connect(endpoint: str, timeout: float):
    if endpoint.startswith("tcp:"):
        _, host, port = endpoint.split(":", 2)
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(timeout)
        sock.connect((host, int(port)))
        return sock
    path = endpoint[5:] if endpoint.startswith("unix:") else endpoint
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    sock.connect(path)
    return sock


def send(endpoint: str, request: dict | str, timeout: float = 3.0) -> str:
    """Send one request and return the broker's raw answer."""
    payload = request if isinstance(request, str) else json.dumps(request)
    sock = _connect(endpoint, timeout)
    try:
        sock.sendall(payload.encode("utf-8"))
        chunks = []
        while True:
            block = sock.recv(4096)
            if not block:
                break
            chunks.append(block)
        return b"".join(chunks).decode("utf-8", "replace")
    finally:
        sock.close()


def send_request(endpoint: str, **kwargs) -> str:
    return send(endpoint, make_request(**kwargs))
