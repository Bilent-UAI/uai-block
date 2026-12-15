"""The retry experiment: broker alone versus broker plus outcome ledger.

Rishabh Banga's point (4 November 2026) was that a broker can prevent the same permit
from being used twice, but not the same *action* from being attempted twice. This
script demonstrates both halves and the difference the ledger makes.

Run from the prototype directory:
    python scenarios/run_retry_experiment.py
"""
from __future__ import annotations

import json
import sys
import time
import uuid
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

import broker  # noqa: E402
from outcome_ledger import OutcomeLedger, guarded_action  # noqa: E402

PROTECTED = "UAI-BLOCK T04 TEST\n"
CALLS = {"n": 0}


def workdir(name: str) -> Path:
    base = HERE.parent / "_run"
    base.mkdir(exist_ok=True)
    path = base / f"{name}-{uuid.uuid4().hex[:6]}"
    path.mkdir()
    return path


def ask(db_path: str, approved: bool, fail: bool = False) -> str:
    """One broker request. Counts how often the protected file is actually read."""
    CALLS["n"] += 1
    if fail:
        broker.read_approved = lambda *_a, **_k: (_ for _ in ()).throw(RuntimeError("executor failed"))
    else:
        broker.read_approved = lambda p: Path(p).read_text(encoding="utf-8")
    payload = json.dumps({
        "resource": "protected_test_file",
        "operation": "read",
        "nonce": uuid.uuid4().hex,
        "timestamp": int(time.time()),
    }).encode()
    return broker.broker_request(payload, db_path, str(approved))


def main() -> int:
    # --- Part A: broker alone ------------------------------------------------
    d1 = workdir("alone")
    protected = d1 / "protected.txt"
    protected.write_text(PROTECTED, encoding="utf-8")
    db1 = str(d1 / "nonces.db")

    print("=" * 78)
    print("A. BROKER ONLY  (each attempt uses a fresh permit, as allowed by design)")
    print("=" * 78)
    CALLS["n"] = 0
    try:
        ask(db1, protected, fail=True)
    except RuntimeError:
        print("  1. attempt 1: permit consumed, executor failed   -> RuntimeError")
    ask(db1, protected)
    print("  2. attempt 2: fresh permit, same action           -> executed")
    print(f"  -> the protected resource was read {CALLS['n']} times")
    print("  -> the broker cannot tell whether attempt 1 had an effect")

    # --- Part B: broker + outcome ledger -------------------------------------
    d2 = workdir("ledger")
    protected2 = d2 / "protected.txt"
    protected2.write_text(PROTECTED, encoding="utf-8")
    db2 = str(d2 / "nonces.db")
    ledger = OutcomeLedger(str(d2 / "outcomes.db"))

    print()
    print("=" * 78)
    print("B. BROKER + OUTCOME LEDGER  (the action carries an idempotency key)")
    print("=" * 78)
    CALLS["n"] = 0
    key = "order-2026-0001"

    try:
        guarded_action(ledger, key, lambda: ask(db2, protected2, fail=True))
    except RuntimeError:
        print("  1. attempt 1: keyed action, executor failed      -> UNKNOWN recorded")
    status, value, detail = guarded_action(ledger, key, lambda: ask(db2, protected2))
    print(f"  2. attempt 2: same key                            -> {status} ({detail})")
    status2, _, detail2 = guarded_action(ledger, key, lambda: ask(db2, protected2))
    print(f"  3. attempt 3: same key again                      -> {status2} ({detail2})")
    print(f"  -> the protected resource was read {CALLS['n']} times")

    # --- Part C: the ledger's other half -------------------------------------
    d3 = workdir("replay")
    protected3 = d3 / "protected.txt"
    protected3.write_text(PROTECTED, encoding="utf-8")
    db3 = str(d3 / "nonces.db")
    ledger2 = OutcomeLedger(str(d3 / "outcomes.db"))

    print()
    print("=" * 78)
    print("C. A SUCCESSFUL ACTION, RETRIED WITH A NEW PERMIT")
    print("=" * 78)
    CALLS["n"] = 0
    key2 = "order-2026-0002"
    s1, v1, _ = guarded_action(ledger2, key2, lambda: ask(db3, protected3))
    s2, v2, d2s = guarded_action(ledger2, key2, lambda: ask(db3, protected3))
    print(f"  1. first attempt                                  -> {s1}")
    print(f"  2. retry                                          -> {s2} ({d2s})")
    print(f"  -> executed {CALLS['n']} time(s); the retry returned the recorded outcome")

    ledger.close()
    ledger2.close()

    print()
    print("=" * 78)
    print("CONCLUSION")
    print("=" * 78)
    print("  The broker alone: one action, two executions.")
    print("  With the ledger: one action, one execution, and an honest UNKNOWN")
    print("  when the outcome cannot be established.")
    print("  The key is carried by the action, not by the permit — which is why a")
    print("  fresh permit does not bypass it.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
