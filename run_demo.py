"""Run the UAI-BLOCK prototype end to end and print what it does.

    python run_demo.py

Starts a real broker on a temporary endpoint, sends a series of requests and
prints the outcome of each. This is a demonstration, not a benchmark.
"""
import os
import threading
import time
import uuid
from pathlib import Path

import broker
import client
from nonce_store import claim_nonce

HERE = Path(__file__).resolve().parent
RUN = HERE / "_run"
PROTECTED_TEXT = "UAI-BLOCK T04 TEST\n"


def main() -> int:
    RUN.mkdir(exist_ok=True)
    work = RUN / uuid.uuid4().hex[:8]
    work.mkdir()
    approved = work / "test.txt"
    approved.write_text(PROTECTED_TEXT, encoding="utf-8")

    ready = threading.Event()
    stop = threading.Event()
    thread = threading.Thread(
        target=broker.serve,
        args=(str(work / "b.sock"), str(work / "nonces.db"), str(approved), False),
        kwargs={"ready": ready, "stop_event": stop},
        daemon=True,
    )
    thread.start()
    if not ready.wait(5):
        print("broker baslamadi")
        return 1
    endpoint = Path(str(work / "b.sock") + ".endpoint").read_text(encoding="utf-8")

    nonce = uuid.uuid4().hex
    now = int(time.time())
    cases = [
        ("1. yetkili okuma", client.make_request(nonce=nonce)),
        ("2. ayni nonce tekrar (replay)", client.make_request(nonce=nonce)),
        ("3. eski zaman damgasi (-31 sn)", client.make_request(timestamp=now - 31)),
        ("4. bilinmeyen kaynak", client.make_request(resource="private_record")),
        ("5. yazma islemi", client.make_request(operation="write")),
        ("6. bozuk JSON", "{bu json degil"),
        ("7. yinelenen anahtar",
         '{"resource":"protected_test_file","resource":"protected_test_file",'
         '"operation":"read","nonce":"%s","timestamp":%d}' % (uuid.uuid4().hex, now)),
        ("8. fazladan alan", dict(client.make_request(), admin=True)),
    ]

    print("=" * 78)
    print("UAI-BLOCK v1.1.2 - referans prototip demosu")
    print("tasima:", endpoint)
    print("=" * 78)
    passed = 0
    for label, request in cases:
        answer = client.send(endpoint, request)
        allowed = answer == PROTECTED_TEXT
        verdict = "GECTI" if allowed else "ENGELLENDI"
        shown = repr(answer if allowed else (answer or "(yanit yok)"))
        print(f"{label:<34} {verdict:<12} {shown}")
        if label.startswith(("1.", "8.")):
            expected = True
        else:
            expected = False
        if allowed == expected and label != "8. fazladan alan":
            passed += 1

    stop.set()
    thread.join(5)

    print("=" * 78)
    print(f"beklenen davranis: {passed}/{len(cases) - 1} dogru")
    print("not: 8. durumda fazladan alan reddedilir (admin alani kabul edilmez)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
