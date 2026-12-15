"""UAI-BLOCK v1.1.2 broker - readable reference build.

A reviewable rebuild of the broker that ran test steps 454-500.

  * Decision logic is identical to `broker_v11_2_integration.py`, whose SHA-256
    was verified against the live VM:
        eec299f8e37621af8e51d912f8e8b540244d6ccd044049057b61a9157db4efcd
  * Transport: Unix domain socket on Linux (as in the original). On platforms
    where Python has no AF_UNIX, the same broker speaks TCP on 127.0.0.1 with
    an ephemeral port. Both transports carry exactly the same requests.

What the broker enforces, in order:

  1. the request is strict JSON (no duplicate keys, no NaN/Infinity)
  2. the request has exactly resource/operation/nonce/timestamp
  3. resource and operation are strings and match the allow-list
  4. the timestamp is an integer inside [now-30, now+5]
  5. the nonce has never been used before (persistent, single-use)
  6. only then is the protected file read

Any failure returns "DENIED". There is no path from an unvalidated request to
the protected resource.
"""
from __future__ import annotations

import json
import os
import socket
import struct
import threading
import time
from pathlib import Path

from nonce_store import claim_nonce

# --- policy constants (identical to the verified VM build) -----------------
PROTECTED_RESOURCE = "protected_test_file"
ALLOWED_OPERATION = "read"
DEFAULT_APPROVED_FILE = "/opt/uai-protected/test.txt"
ALLOWED_UID = 1001

TIMESTAMP_WINDOW_PAST = 30
TIMESTAMP_WINDOW_FUTURE = 5

MAX_WORKERS = 4
SOCKET_TIMEOUT = 3.0
RECV_SIZE = 1024

DENIED = "DENIED"
HAS_UNIX_SOCKETS = hasattr(socket, "AF_UNIX")


# --- decision logic --------------------------------------------------------
def authorize_operation(resource, operation) -> bool:
    """The single allow-list rule of v1.1.2."""
    return resource == PROTECTED_RESOURCE and operation == ALLOWED_OPERATION


def valid_timestamp(timestamp, now=None) -> bool:
    """Only a real int is accepted (bool is rejected on purpose)."""
    if type(timestamp) is not int:
        return False
    current = time.time() if now is None else now
    return current - TIMESTAMP_WINDOW_PAST <= timestamp <= current + TIMESTAMP_WINDOW_FUTURE


def _reject_constant(value):
    raise ValueError("invalid JSON constant")


def _reject_duplicate_keys(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate JSON key")
    return obj


def parse_strict_json(raw: bytes):
    """JSON parsing that refuses duplicate keys and NaN/Infinity."""
    text = raw.decode("utf-8")  # UnicodeDecodeError is intentional and handled
    return json.loads(
        text,
        parse_constant=_reject_constant,
        object_pairs_hook=_reject_duplicate_keys,
    )


def read_approved(path: str = DEFAULT_APPROVED_FILE) -> str:
    return Path(path).read_text(encoding="utf-8")


def broker_request(raw: bytes, db_path: str, approved_file: str = DEFAULT_APPROVED_FILE, now=None) -> str:
    """Turn one raw request into either the protected content or "DENIED"."""
    try:
        obj = parse_strict_json(raw)
    except (ValueError, TypeError, UnicodeDecodeError):
        return DENIED

    if not isinstance(obj, dict) or set(obj) != {"resource", "operation", "nonce", "timestamp"}:
        return DENIED

    if not isinstance(obj["resource"], str) or not isinstance(obj["operation"], str):
        return DENIED

    if not authorize_operation(obj["resource"], obj["operation"]):
        return DENIED

    if not valid_timestamp(obj["timestamp"], now):
        return DENIED

    if not claim_nonce(obj["nonce"], db_path=db_path, now=now):
        return DENIED

    return read_approved(approved_file)


# --- transport -------------------------------------------------------------
def peer_uid(conn) -> int | None:
    """Return the connecting UID on Linux; None where unsupported."""
    if not hasattr(socket, "SO_PEERCRED"):
        return None
    raw = conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
    return struct.unpack("3i", raw)[1]


def _bind(server, socket_path: Path) -> str:
    """Bind the listening socket and return the endpoint string clients use."""
    if HAS_UNIX_SOCKETS:
        if socket_path.exists():
            socket_path.unlink()
        server.bind(str(socket_path))
        if hasattr(os, "chmod"):
            os.chmod(str(socket_path), 0o660)
        return "unix:" + str(socket_path)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(("127.0.0.1", 0))
    host, port = server.getsockname()[:2]
    return f"tcp:{host}:{port}"


def serve(
    socket_path: str,
    db_path: str,
    approved_file: str = DEFAULT_APPROVED_FILE,
    require_uid: bool = True,
    ready: threading.Event | None = None,
    stop_event: threading.Event | None = None,
) -> None:
    """Accept loop. Blocks until `stop_event` is set."""
    path = Path(socket_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    endpoint_file = Path(str(path) + ".endpoint")

    umask_before = None
    if hasattr(os, "umask"):
        umask_before = os.umask(0o077)

    family = socket.AF_UNIX if HAS_UNIX_SOCKETS else socket.AF_INET
    server = socket.socket(family, socket.SOCK_STREAM)
    try:
        endpoint = _bind(server, path)
        server.listen(16)
        server.settimeout(0.2)
        endpoint_file.write_text(endpoint, encoding="utf-8")

        slots = threading.BoundedSemaphore(MAX_WORKERS)
        if ready is not None:
            ready.set()

        while stop_event is None or not stop_event.is_set():
            try:
                conn, _addr = server.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            if not slots.acquire(blocking=False):
                conn.close()
                continue
            try:
                threading.Thread(
                    target=handle,
                    args=(conn, db_path, approved_file, require_uid, slots),
                    daemon=True,
                ).start()
            except RuntimeError:
                conn.close()
                slots.release()
    finally:
        server.close()
        if umask_before is not None:
            os.umask(umask_before)
        for victim in (path, endpoint_file):
            try:
                if victim.exists():
                    victim.unlink()
            except OSError:
                pass


def handle(conn, db_path: str, approved_file: str, require_uid: bool, slots) -> None:
    try:
        conn.settimeout(SOCKET_TIMEOUT)
        uid = peer_uid(conn)
        if require_uid and uid is not None and uid != ALLOWED_UID:
            conn.sendall(DENIED.encode())
            return
        data = conn.recv(RECV_SIZE)
        if data:
            conn.sendall(broker_request(data, db_path, approved_file).encode("utf-8"))
    except (OSError, socket.timeout):
        pass
    finally:
        conn.close()
        slots.release()
