"""Behavioural tests for the UAI-BLOCK v1.1.2 reference prototype.

Run:  python -m unittest tests.test_prototype -v

The suite covers the same ground as the VM test log (steps 454-500):
authorised read, replay, stale/future timestamps, malformed JSON, duplicate
keys, schema violations, unknown resource, wrong operation and concurrency.
"""
import json
import os
import secrets
import socket
import threading
import uuid
import time
import unittest
from pathlib import Path

import broker
import client
from nonce_store import claim_nonce, valid_nonce_shape

HERE = Path(__file__).resolve().parent.parent
# short path: AF_UNIX on Windows is limited to ~108 characters
RUN_DIR = Path(__file__).resolve().parents[3] / "_run"          # short-ish path: AF_UNIX on Windows has a ~108 char limit
PROTECTED_TEXT = "UAI-BLOCK T04 TEST\n"


def free_nonce() -> str:
    return secrets.token_hex(16)


def make_run_dir() -> str:
    """Create a work directory with normal (inherited) permissions.

    tempfile.mkdtemp() sets mode 0700, which on Windows drops the sandbox
    identity from the ACL and makes the directory unusable here.
    """
    RUN_DIR.mkdir(exist_ok=True)
    path = RUN_DIR / uuid.uuid4().hex[:8]
    os.makedirs(path)
    return str(path)


class BrokerCase(unittest.TestCase):
    """Starts a real broker on a real AF_UNIX socket and talks to it."""

    def setUp(self):
        RUN_DIR.mkdir(exist_ok=True)
        self.tmp = make_run_dir()
        self.sock = os.path.join(self.tmp, "b.sock")
        self.db = os.path.join(self.tmp, "nonces.db")
        self.approved = os.path.join(self.tmp, "test.txt")
        Path(self.approved).write_text(PROTECTED_TEXT, encoding="utf-8")

        self.ready = threading.Event()
        self.stop = threading.Event()
        self.thread = threading.Thread(
            target=broker.serve,
            args=(self.sock, self.db, self.approved, False),
            kwargs={"ready": self.ready, "stop_event": self.stop},
            daemon=True,
        )
        self.thread.start()
        self.assertTrue(self.ready.wait(5), "broker did not start")
        self.endpoint = Path(str(self.sock) + ".endpoint").read_text(encoding="utf-8")

    def tearDown(self):
        self.stop.set()
        self.thread.join(5)

    # --- helpers -----------------------------------------------------------
    def ask(self, **kwargs) -> str:
        return client.send_request(self.endpoint, **kwargs)

    def raw(self, text: str) -> str:
        return client.send(self.endpoint, text)


class PolicyTests(BrokerCase):
    def test_01_authorised_read(self):
        self.assertEqual(self.ask(), PROTECTED_TEXT)

    def test_02_replay_denied(self):
        nonce = free_nonce()
        self.assertEqual(self.ask(nonce=nonce), PROTECTED_TEXT)
        self.assertEqual(self.ask(nonce=nonce), broker.DENIED)

    def test_03_unknown_resource_denied(self):
        self.assertEqual(self.ask(resource="other_file"), broker.DENIED)

    def test_04_wrong_operation_denied(self):
        self.assertEqual(self.ask(operation="write"), broker.DENIED)

    def test_05_uppercase_operation_denied(self):
        self.assertEqual(self.ask(operation="READ"), broker.DENIED)

    def test_06_stale_timestamp_denied(self):
        self.assertEqual(self.ask(timestamp=int(time.time()) - 31), broker.DENIED)

    def test_07_future_timestamp_denied(self):
        self.assertEqual(self.ask(timestamp=int(time.time()) + 6), broker.DENIED)

    def test_08_timestamp_as_string_denied(self):
        req = client.make_request()
        req["timestamp"] = str(req["timestamp"])
        self.assertEqual(client.send(self.endpoint, req), broker.DENIED)


class ParsingTests(BrokerCase):
    def test_09_broken_json_denied(self):
        self.assertEqual(self.raw("{not json"), broker.DENIED)

    def test_10_null_denied(self):
        self.assertEqual(self.raw("null"), broker.DENIED)

    def test_11_empty_request_returns_nothing(self):
        # The broker only answers when it received bytes; an empty connection
        # is dropped after the socket timeout. Either way, no content leaks.
        try:
            answer = self.raw("")
        except (socket.timeout, TimeoutError):
            answer = ""
        self.assertNotIn(PROTECTED_TEXT, answer)

    def test_12_duplicate_key_denied(self):
        good = client.make_request()
        text = (
            '{"resource":"protected_test_file","resource":"protected_test_file",'
            f'"operation":"read","nonce":"{good["nonce"]}","timestamp":{good["timestamp"]}}}'
        )
        self.assertEqual(self.raw(text), broker.DENIED)

    def test_13_extra_field_denied(self):
        req = client.make_request()
        req["admin"] = True
        self.assertEqual(client.send(self.endpoint, req), broker.DENIED)

    def test_14_missing_field_denied(self):
        req = client.make_request()
        del req["operation"]
        self.assertEqual(client.send(self.endpoint, req), broker.DENIED)

    def test_15_nonce_too_short_denied(self):
        self.assertEqual(self.ask(nonce="abcd"), broker.DENIED)

    def test_16_nonce_non_hex_denied(self):
        self.assertEqual(self.ask(nonce="z" * 32), broker.DENIED)

    def test_17_nonce_numeric_denied(self):
        req = client.make_request()
        req["nonce"] = 12345678
        self.assertEqual(client.send(self.endpoint, req), broker.DENIED)


class ConcurrencyTests(BrokerCase):
    def test_18_same_nonce_twenty_threads_one_winner(self):
        nonce = free_nonce()
        results = []
        lock = threading.Lock()

        def fire():
            answer = self.ask(nonce=nonce)
            with lock:
                results.append(answer)

        threads = [threading.Thread(target=fire) for _ in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)

        # Four worker slots; surplus connections are refused rather than queued
        # (fail closed), so they arrive as an empty answer.
        self.assertEqual(results.count(PROTECTED_TEXT), 1)
        losers = [r for r in results if r != PROTECTED_TEXT]
        self.assertTrue(all(r in (broker.DENIED, "") for r in losers),
                        f"unexpected answers: {sorted(set(losers))}")


class NonceStoreTests(unittest.TestCase):
    def setUp(self):
        RUN_DIR.mkdir(exist_ok=True)
        self.tmp = make_run_dir()
        self.db = os.path.join(self.tmp, "n.db")

    def test_19_first_claim_wins(self):
        nonce = free_nonce()
        self.assertTrue(claim_nonce(nonce, db_path=self.db))
        self.assertFalse(claim_nonce(nonce, db_path=self.db))

    def test_20_nonce_shape(self):
        self.assertTrue(valid_nonce_shape("a" * 32))
        self.assertFalse(valid_nonce_shape("A" * 32))
        self.assertFalse(valid_nonce_shape("a" * 31))
        self.assertFalse(valid_nonce_shape(None))

    def test_21_expiry_frees_the_slot(self):
        nonce = free_nonce()
        now = 1000.0
        self.assertTrue(claim_nonce(nonce, db_path=self.db, now=now, ttl=35))
        # still inside the retention window
        self.assertFalse(claim_nonce(nonce, db_path=self.db, now=now + 34))
        # after the window the record is purged, so the same nonce is fresh again
        self.assertTrue(claim_nonce(nonce, db_path=self.db, now=now + 36, ttl=35))

    def test_22_capacity_is_enforced(self):
        now = 1000.0
        self.assertTrue(claim_nonce(free_nonce(), db_path=self.db, now=now, capacity=2))
        self.assertTrue(claim_nonce(free_nonce(), db_path=self.db, now=now, capacity=2))
        self.assertFalse(claim_nonce(free_nonce(), db_path=self.db, now=now, capacity=2))

    def test_23_survives_reopen(self):
        nonce = free_nonce()
        self.assertTrue(claim_nonce(nonce, db_path=self.db))
        # a brand new connection to the same file still remembers the nonce
        self.assertFalse(claim_nonce(nonce, db_path=self.db))


if __name__ == "__main__":
    unittest.main(verbosity=2)
