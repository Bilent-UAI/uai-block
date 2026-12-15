"""Single-use nonce store for the UAI-BLOCK broker.

Clean-room rewrite of `/var/lib/uai-broker/nonces_v11_2.db` logic.

The original shipped with obfuscated SQL (`chr(66)+chr(69)...`), which made it
unreadable and therefore un-auditable. This module implements the same
behaviour in plain, reviewable code:

  * a nonce is a 32-character lowercase hex string
  * each nonce may be claimed exactly once (replay is denied)
  * a claimed nonce expires NONCE_TTL_SECONDS after it was claimed
  * at most MAX_ACTIVE_NONCES unexpired nonces may exist at any moment
  * everything is durable in SQLite, so a broker restart does not forget them

Behaviour is pinned by tests/test_prototype.py.
"""
from __future__ import annotations

import sqlite3
import time

DEFAULT_DB_PATH = "/var/lib/uai-broker/nonces_v11_2.db"
NONCE_TTL_SECONDS = 35
MAX_ACTIVE_NONCES = 10000
NONCE_LENGTH = 32
HEX_DIGITS = frozenset("0123456789abcdef")

SCHEMA = """
CREATE TABLE IF NOT EXISTS used_nonces (
    nonce      TEXT PRIMARY KEY,
    expires_at REAL NOT NULL
)
"""


def valid_nonce_shape(nonce) -> bool:
    """A nonce must be exactly 32 lowercase hex characters."""
    if not isinstance(nonce, str) or len(nonce) != NONCE_LENGTH:
        return False
    return all(c in HEX_DIGITS for c in nonce)


def open_nonce_db(path: str = DEFAULT_DB_PATH, timeout: float = 3.0) -> sqlite3.Connection:
    """Open (and if necessary create) the nonce database."""
    connection = sqlite3.connect(path, timeout=timeout)
    connection.execute(SCHEMA)
    return connection


def claim_nonce(
    nonce,
    db_path: str = DEFAULT_DB_PATH,
    now: float | None = None,
    ttl: int = NONCE_TTL_SECONDS,
    capacity: int = MAX_ACTIVE_NONCES,
) -> bool:
    """Try to claim `nonce`. Returns True on first use, False on replay/overflow.

    The whole check-and-insert runs inside one transaction, so two concurrent
    callers cannot both win.
    """
    if not valid_nonce_shape(nonce):
        return False

    when = time.time() if now is None else now
    connection = open_nonce_db(db_path)
    try:
        with connection:  # one transaction: BEGIN ... COMMIT
            # 1. drop expired nonces so the table cannot grow without bound
            connection.execute("DELETE FROM used_nonces WHERE expires_at < ?", (when,))
            # 2. replay check
            if connection.execute(
                "SELECT 1 FROM used_nonces WHERE nonce = ?", (nonce,)
            ).fetchone():
                return False
            # 3. capacity guard
            active = connection.execute("SELECT COUNT(*) FROM used_nonces").fetchone()[0]
            if active >= capacity:
                return False
            # 4. claim it
            connection.execute(
                "INSERT INTO used_nonces(nonce, expires_at) VALUES (?, ?)",
                (nonce, when + ttl),
            )
            return True
    finally:
        connection.close()


def active_count(db_path: str = DEFAULT_DB_PATH, now: float | None = None) -> int:
    """Number of nonces that are still inside their retention window."""
    when = time.time() if now is None else now
    connection = open_nonce_db(db_path)
    try:
        return connection.execute(
            "SELECT COUNT(*) FROM used_nonces WHERE expires_at >= ?", (when,)
        ).fetchone()[0]
    finally:
        connection.close()
