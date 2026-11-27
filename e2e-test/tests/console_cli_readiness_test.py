# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.

import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from console_cli_readiness import check_progress, check_unavailable, observe_unavailable


def failed(generation=24, checked=10000, age=2705, state="current"):
    return {"ready": False, "live": True,
            "chunks": "unavailable" if state == "current" else "unknown",
            "details": {"chunks": "DiskIO read exceeded the readiness deadline"},
            "reasons": ["chunks"] if state == "current" else ["observation-expired"],
            "observation": {"generation": generation, "checked_at_unix_ms": checked,
                            "age_ms": age, "max_age_ms": 3000, "state": state}}


def advancing():
    return [{"responses": [failed(24, 10000), failed(26, 10500), failed(25, 10100, 3071, "expired")]},
            {"responses": [failed(25, 12000), failed(27, 12500), failed(26, 12100)]},
            {"responses": [failed(26, 14000), failed(28, 14500), failed(27, 14100)]}]


class UnavailableProgressTest(unittest.TestCase):
    def test_expired_negative_evidence_keeps_truthful_age_and_continuous_progress(self):
        check_progress(advancing(), 3)

    def test_three_second_quantized_boundary_allows_both_states(self):
        for state in ("current", "expired"):
            check_unavailable([failed(age=3000, state=state)], 1)

    def test_stalled_sampler_fails_even_when_its_last_sample_is_current(self):
        history = [{"responses": [failed()]} for _ in range(4)]
        with self.assertRaisesRegex(AssertionError, "Sampler did not advance twice"):
            check_progress(history, 1)

    def test_one_stalled_endpoint_cannot_hide_behind_healthy_siblings(self):
        history = advancing()
        for sample in history:
            sample["responses"][1] = failed()
        with self.assertRaisesRegex(AssertionError, "Sampler did not advance twice"):
            check_progress(history, 3)

    def test_missing_error_ready_or_inconsistent_freshness_samples_are_rejected(self):
        for value in ({"error": "health request timed out"},
                      dict(failed(), ready=True),
                      failed(age=3071),
                      failed(age=2999, state="expired"),
                      dict(failed(), details={})):
            with self.subTest(value=value), self.assertRaises(AssertionError):
                check_unavailable([value], 1)

    def test_timestamp_refresh_without_a_new_generation_and_regression_are_rejected(self):
        for generation, checked in ((24, 11000), (23, 12000), (25, 9999)):
            history = copy.deepcopy(advancing())
            history[1]["responses"][0] = failed(generation, checked)
            with self.subTest(generation=generation, checked=checked), self.assertRaises(AssertionError):
                check_progress(history, 3)

    def test_missing_endpoint_is_rejected(self):
        history = advancing()
        history[1]["responses"].pop()
        with self.assertRaises(AssertionError):
            check_progress(history, 3)

    def observe(self, snapshot, exercised, endpoints=3):
        """Run the observation on a clock that only its own sleeps and samples move."""
        clock = [0.0]

        def sleep(seconds):
            clock[0] += seconds

        def sample():
            clock[0] += 0.1
            return snapshot(clock[0])

        with tempfile.TemporaryDirectory() as directory, \
                patch("console_cli_readiness.time.monotonic", side_effect=lambda: clock[0]), \
                patch("console_cli_readiness.time.sleep", side_effect=sleep):
            try:
                observe_unavailable(directory, sample, endpoints, lambda: exercised(clock[0]))
            finally:
                self.report = json.loads((Path(directory) / "access-health-paused-history.json").read_text())
        return clock[0]

    def test_the_record_starts_once_the_fault_was_exercised_and_ends_at_two_sampler_advances(self):
        def snapshot(now):
            generation = int(now // 2) + 1
            return [failed(generation, generation * 2000) for _ in range(3)]

        ended = self.observe(snapshot, lambda now: now >= 17)
        samples = self.report["samples"]
        self.assertIsNone(self.report["failure"])
        self.assertGreaterEqual(self.report["exercised_after_seconds"], 17)
        self.assertGreaterEqual(samples[0]["elapsed_seconds"], 17)
        generations = {sample["responses"][0]["observation"]["generation"] for sample in samples}
        self.assertEqual(len(generations), 3)
        # Two sampler periods after the fault showed, not a fixed outage length.
        self.assertLess(ended, 17 + 3 * 2)

    def test_a_ready_endpoint_before_the_record_delays_it_and_fails_inside_it(self):
        def recovering(now):
            generation = int(now // 2) + 1
            value = failed(generation, generation * 2000)
            return [dict(value, ready=True) if now < 4 else value]

        self.observe(recovering, lambda now: True, endpoints=1)
        self.assertGreaterEqual(self.report["samples"][0]["elapsed_seconds"], 4)
        self.assertTrue(self.report["last_sample_before_the_record"]["responses"][0]["ready"])

        def relapsing(now):
            generation = int(now // 2) + 1
            value = failed(generation, generation * 2000)
            return [dict(value, ready=True) if now >= 1 else value]

        with self.assertRaises(AssertionError):
            self.observe(relapsing, lambda now: True, endpoints=1)
        self.assertTrue(self.report["samples"][-1]["responses"][0]["ready"])
        self.assertIsNotNone(self.report["failure"])

    def test_an_outage_whose_fault_never_shows_ends_at_its_budget(self):
        with self.assertRaisesRegex(AssertionError, "did not show its fault"):
            self.observe(lambda now: [failed()], lambda now: False, endpoints=1)
        self.assertEqual(self.report["samples"], [])
        self.assertIsNone(self.report["exercised_after_seconds"])
        self.assertIsNotNone(self.report["failure"])

    def test_a_stalled_sampler_ends_the_record_at_its_budget(self):
        with self.assertRaisesRegex(AssertionError, "did not show its fault and two sampler advances"):
            self.observe(lambda now: [failed()], lambda now: True, endpoints=1)
        self.assertGreater(len(self.report["samples"]), 1)


if __name__ == "__main__":
    unittest.main()
