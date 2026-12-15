"""Tests for the outcome ledger, and the retry experiment it enables.

Run from the prototype directory:
    python -m unittest tests.test_outcome_ledger -v
"""
import json
import os
import sys
import unittest
import uuid
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(HERE))

from outcome_ledger import (  # noqa: E402
    EXECUTED, FAILED, UNKNOWN, OutcomeLedger, guarded_action,
)

RUN_DIR = Path(__file__).resolve().parents[3] / "_run"


def make_dir() -> str:
    RUN_DIR.mkdir(exist_ok=True)
    path = RUN_DIR / uuid.uuid4().hex[:8]
    os.makedirs(path)
    return str(path)


class Counter:
    """A side effect we can count: how many times did it actually happen?"""

    def __init__(self):
        self.calls = 0

    def succeed(self, value="done"):
        self.calls += 1
        return value

    def explode(self):
        self.calls += 1
        raise RuntimeError("executor failed")


class RetryTests(unittest.TestCase):
    def setUp(self):
        self.dir = make_dir()
        self.ledger = OutcomeLedger(os.path.join(self.dir, "outcomes.db"))
        self.counter = Counter()

    def tearDown(self):
        self.ledger.close()

    def test_01_first_call_executes(self):
        status, value, _ = guarded_action(self.ledger, "k1", self.counter.succeed)
        self.assertEqual(status, "EXECUTED")
        self.assertEqual(value, "done")
        self.assertEqual(self.counter.calls, 1)

    def test_02_replay_does_not_execute_again(self):
        guarded_action(self.ledger, "k1", self.counter.succeed)
        status, value, _ = guarded_action(self.ledger, "k1", self.counter.succeed)
        self.assertEqual(status, "REPLAYED")
        self.assertEqual(self.counter.calls, 1, "the action must not run twice")

    def test_03_failure_is_recorded_as_unknown(self):
        with self.assertRaises(RuntimeError):
            guarded_action(self.ledger, "k1", self.counter.explode)
        record = self.ledger.get("k1")
        self.assertEqual(record["state"], UNKNOWN)
        self.assertIn("RuntimeError", record["detail"])

    def test_04_unknown_is_never_retried(self):
        try:
            guarded_action(self.ledger, "k1", self.counter.explode)
        except RuntimeError:
            pass
        status, _, detail = guarded_action(self.ledger, "k1", self.counter.succeed)
        self.assertEqual(status, "REFUSED")
        self.assertIn("human review", detail)
        self.assertEqual(self.counter.calls, 1, "the retry must not execute")

    def test_05_new_key_is_allowed(self):
        try:
            guarded_action(self.ledger, "k1", self.counter.explode)
        except RuntimeError:
            pass
        status, _, _ = guarded_action(self.ledger, "k2", self.counter.succeed)
        self.assertEqual(status, "EXECUTED")
        self.assertEqual(self.counter.calls, 2)

    def test_06_clean_failure_may_be_retried(self):
        self.ledger.begin("k1")
        self.ledger.finish("k1", FAILED, "nothing happened")
        status, _, _ = guarded_action(self.ledger, "k1", self.counter.succeed)
        self.assertEqual(status, "RETRIED")
        self.assertEqual(self.counter.calls, 1)

    def test_07_in_progress_is_refused(self):
        self.ledger.begin("k1")  # simulate a crash between begin and finish
        status, _, detail = guarded_action(self.ledger, "k1", self.counter.succeed)
        self.assertEqual(status, "REFUSED")
        self.assertIn("in progress", detail)
        self.assertEqual(self.counter.calls, 0)

    def test_08_empty_key_rejected(self):
        with self.assertRaises(ValueError):
            guarded_action(self.ledger, "", self.counter.succeed)

    def test_09_state_survives_reopen(self):
        guarded_action(self.ledger, "k1", self.counter.succeed)
        self.ledger.close()
        other = OutcomeLedger(os.path.join(self.dir, "outcomes.db"))
        status, _, _ = guarded_action(other, "k1", self.counter.succeed)
        self.assertEqual(status, "REPLAYED")
        self.assertEqual(self.counter.calls, 1)
        other.close()


class ContrastTests(unittest.TestCase):
    """The point of the exercise: what happens WITHOUT the ledger."""

    def test_10_without_ledger_a_retry_executes_twice(self):
        counter = Counter()
        counter.succeed()
        counter.succeed()  # nothing stops the second attempt
        self.assertEqual(counter.calls, 2, "this is the gap the ledger closes")

    def test_11_with_ledger_it_executes_once(self):
        directory = make_dir()
        ledger = OutcomeLedger(os.path.join(directory, "o.db"))
        counter = Counter()
        guarded_action(ledger, "same-key", counter.succeed)
        guarded_action(ledger, "same-key", counter.succeed)
        self.assertEqual(counter.calls, 1)
        ledger.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
