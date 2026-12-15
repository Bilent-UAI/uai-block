"""Outcome ledger — closes the retry gap identified by Rishabh Banga (4 Nov 2026).

The broker prevents a *permit* from being used twice. It cannot prevent an *action*
from being attempted twice, because a caller who obtains a fresh permit is allowed to
try again — and the broker has no way to know whether the first attempt already had
an effect.

This module adds the missing half: an idempotency key carried by the action itself,
and a persistent record of what happened to it. A retry therefore consults the past,
not just the permit.

States
------
    PENDING    begun, outcome not yet known
    EXECUTED   the action ran and returned a value
    FAILED     the action ran and failed in a defined way
    UNKNOWN    the action may or may not have had an effect

Rules
-----
    * a key may be begun once; a second begin is refused
    * EXECUTED replays the recorded value without executing again
    * UNKNOWN is never retried automatically — a human must decide
    * FAILED may be retried (the caller knows nothing happened)

The last rule is a design choice, and a debatable one: a failure that occurred *after*
an external side effect would look identical to a clean failure. Recording it as
FAILED is therefore only honest when the action is known to be atomic.
"""
from __future__ import annotations

import json
import sqlite3
import threading
import time

PENDING = "PENDING"
EXECUTED = "EXECUTED"
FAILED = "FAILED"
UNKNOWN = "UNKNOWN"

NEW = "NEW"
IN_PROGRESS = "IN_PROGRESS"
DONE = "DONE"

SCHEMA = """
CREATE TABLE IF NOT EXISTS outcomes (
    idem_key   TEXT PRIMARY KEY,
    state      TEXT NOT NULL,
    detail     TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
)
"""


class OutcomeLedger:
    def __init__(self, path: str = ":memory:", clock=time.time):
        self.db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.db.execute(SCHEMA)
        self.lock = threading.RLock()
        self.clock = clock

    # -- state transitions -------------------------------------------------
    def begin(self, idem_key: str) -> tuple[str, str | None]:
        """Try to take ownership of a key.

        Returns (NEW, None) if the caller now owns it, otherwise
        (IN_PROGRESS | DONE, state) so the caller can decide.
        """
        if not isinstance(idem_key, str) or not idem_key.strip():
            raise ValueError("idempotency key must be a non-empty string")
        now = self.clock()
        with self.lock:
            try:
                self.db.execute(
                    "INSERT INTO outcomes(idem_key, state, detail, created_at, updated_at) "
                    "VALUES (?,?,?,?,?)",
                    (idem_key, PENDING, None, now, now),
                )
                return NEW, None
            except sqlite3.IntegrityError:
                pass
            row = self.db.execute(
                "SELECT state, detail FROM outcomes WHERE idem_key = ?", (idem_key,)
            ).fetchone()
            if not row:
                # lost a race with a delete; treat as new
                return NEW, None
            state, detail = row
            if state == PENDING:
                return IN_PROGRESS, state
            return DONE, state

    def finish(self, idem_key: str, state: str, detail: str | None = None) -> None:
        if state not in (EXECUTED, FAILED, UNKNOWN):
            raise ValueError(f"invalid final state: {state}")
        with self.lock:
            self.db.execute(
                "UPDATE outcomes SET state = ?, detail = ?, updated_at = ? WHERE idem_key = ?",
                (state, detail, self.clock(), idem_key),
            )

    def get(self, idem_key: str):
        row = self.db.execute(
            "SELECT state, detail, updated_at FROM outcomes WHERE idem_key = ?", (idem_key,)
        ).fetchone()
        return None if row is None else {"state": row[0], "detail": row[1], "updated_at": row[2]}

    def close(self) -> None:
        self.db.close()


class OutcomeUnknown(RuntimeError):
    """The action may or may not have had an effect; a human must decide."""


def guarded_action(ledger: OutcomeLedger, idem_key: str, action):
    """Run `action()` at most once per idempotency key.

    Returns (status, value, detail) where status is one of
        "EXECUTED"   ran now
        "REPLAYED"   already executed earlier; value is the recorded result
        "REFUSED"    a previous attempt is in progress or ended UNKNOWN
        "RETRIED"    a previous attempt failed cleanly; ran now
    """
    status, state = ledger.begin(idem_key)
    was_retry = False

    if status == IN_PROGRESS:
        return "REFUSED", None, "a previous attempt is still in progress"

    if status == DONE:
        record = ledger.get(idem_key)
        current = record["state"]
        if current == EXECUTED:
            return "REPLAYED", record["detail"], "returned the recorded outcome"
        if current == UNKNOWN:
            return "REFUSED", None, "outcome unknown; human review required"
        if current == FAILED:
            # a clean failure means nothing happened, so a retry is allowed
            with ledger.lock:
                ledger.db.execute(
                    "UPDATE outcomes SET state = ?, detail = NULL, updated_at = ? WHERE idem_key = ?",
                    (PENDING, ledger.clock(), idem_key),
                )
            was_retry = True
        else:
            return "REFUSED", None, f"unexpected state {current}"

    try:
        value = action()
    except Exception as exc:  # noqa: BLE001 - the point is to record it
        ledger.finish(idem_key, UNKNOWN, f"{type(exc).__name__}: {exc}")
        raise
    ledger.finish(idem_key, EXECUTED, json.dumps(value, ensure_ascii=False, default=str))
    return ("RETRIED" if was_retry else "EXECUTED"), value, None
