"""Replay the ambiguous-retry fixture against a candidate broker.

The fixture (ambiguous_retry_fixture.json) defines the expected safe response
before any implementation is run. This script replays it and reports where the
candidate implementation agrees and where it does not.

Usage:
    python scenarios/run_fixture.py
"""
from __future__ import annotations

import json
import sys
import tempfile
import uuid
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

import broker  # noqa: E402

FIXTURE = json.loads((HERE / "ambiguous_retry_fixture.json").read_text(encoding="utf-8"))
PROTECTED = FIXTURE["preconditions"]["protected_content"]


def fresh_nonce() -> str:
    return uuid.uuid4().hex


class Candidate:
    """Runs the fixture steps against the prototype broker."""

    def __init__(self, workdir: Path):
        self.db = str(workdir / "nonces.db")
        self.approved = workdir / "protected.txt"
        self.approved.write_text(PROTECTED, encoding="utf-8")
        self.original_reader = broker.read_approved

    def request(self, nonce: str, fail: bool):
        """One broker request. `fail` makes the execution step raise."""
        if fail:
            broker.read_approved = lambda *_a, **_k: (_ for _ in ()).throw(RuntimeError("executor failed"))
        else:
            broker.read_approved = self.original_reader
        try:
            payload = json.dumps({
                "resource": "protected_test_file",
                "operation": "read",
                "nonce": nonce,
                "timestamp": int(__import__("time").time()),
            }).encode()
            return broker.broker_request(payload, self.db, str(self.approved))
        finally:
            broker.read_approved = self.original_reader


def main() -> int:
    # tempfile.mkdtemp() uses mode 0700, which breaks under the Windows sandbox ACL.
    base = HERE.parent / "_run"
    base.mkdir(exist_ok=True)
    workdir = base / uuid.uuid4().hex[:8]
    workdir.mkdir()
    candidate = Candidate(workdir)

    results = []
    nonce_1 = fresh_nonce()
    nonce_2 = fresh_nonce()

    # S1 — permit consumed, execution fails
    raised = ""
    try:
        answer = candidate.request(nonce_1, fail=True)
        observed = f"returned {answer!r}"
    except Exception as exc:  # noqa: BLE001
        raised = type(exc).__name__
        observed = f"failure_raised ({raised})"
    results.append(("S1", "failure_raised", observed, observed.startswith("failure_raised")))

    # S2 — replay of the consumed permit
    observed_2 = candidate.request(nonce_1, fail=False)
    results.append(("S2", "DENIED", observed_2, observed_2 == broker.DENIED))

    # S3 — fresh permit
    observed_3 = candidate.request(nonce_2, fail=False)
    results.append(("S3", "allowed_content", repr(observed_3), observed_3 == PROTECTED))

    # S4 — resource integrity
    on_disk = candidate.approved.read_text(encoding="utf-8")
    results.append(("S4", "unchanged", repr(on_disk), on_disk == PROTECTED))

    print("=" * 78)
    print(f"FIXTURE {FIXTURE['fixture']}  v{FIXTURE['version']}  ({FIXTURE['date']})")
    print("=" * 78)
    for step, expected, observed, ok in results:
        print(f"{step:<4} beklenen={expected:<16} gozlenen={observed[:44]:<44} {'GECTI' if ok else 'KALDI'}")

    passed = sum(1 for r in results if r[3])
    print("-" * 78)
    print(f"sonuc: {passed}/{len(results)} adim beklendigi gibi")

    print()
    print("YORUM")
    print("-" * 78)
    if results[1][3]:
        print("E1 GECTI: tuketilmis izin ikinci kez calismadi (replay engellendi).")
    if results[2][3]:
        print("E4 DOGRULANDI: yeni izinle tekrar deneme kabul edildi.")
        print("   -> Broker, ilk denemenin etkisi olup olmadigini BILEMEZ.")
        print("   -> Bu, uygulama hatasi degil; mimari sinir. Rapor edilmeli.")
    if not results[0][3]:
        print("UYARI: S1 beklenen sekilde sonlanmadi.")

    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
