# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.

import json
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from case_times import longest_first, previous_seconds


def record(run, fixture, case, start, clients, status="pass"):
    directory = run / fixture
    directory.mkdir(parents=True)
    (directory / "case.json").write_text(json.dumps({"case": case}))
    (directory / "timing.json").write_text(json.dumps({"status": status, "start": start}))
    for index, seconds in enumerate(clients):
        (directory / f"client-{index}.json").write_text(json.dumps({"seconds": seconds}))


class CaseTimesTest(unittest.TestCase):
    def test_a_case_takes_its_time_from_the_newest_earlier_run_that_passed_it(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            older, newer, current = root / "run-older", root / "run-newer", root / "run-current"
            record(older, "a", "slow", 10, (100,))
            record(older, "b", "only-older", 5, (1, 2))
            record(newer, "a", "slow", 10, (50, 5))
            record(newer, "c", "failed", 10, (500,), status="failed")
            record(current, "a", "slow", 1, (1,))
            (newer / "d").mkdir()
            (newer / "d" / "case.json").write_text("not json")
            os.utime(older, (1, 1))
            os.utime(newer, (2, 2))
            os.utime(current, (3, 3))
            seconds = previous_seconds(root, current)
            self.assertEqual(seconds, {"slow": 65, "only-older": 8})
            # Only the last runs are read.
            self.assertEqual(previous_seconds(root, current, runs=1), {"slow": 65})
        self.assertEqual(previous_seconds(Path(root) / "absent"), {})

    def test_slow_cases_come_first_and_unknown_ones_keep_their_order(self):
        cases = [SimpleNamespace(name=name) for name in ("new-one", "quick", "slow", "new-two", "middle")]
        ordered = longest_first(cases, {"quick": 5, "slow": 90, "middle": 40})
        self.assertEqual([case.name for case in ordered], ["slow", "middle", "quick", "new-one", "new-two"])
        self.assertEqual(longest_first(cases, {}), cases)


if __name__ == "__main__":
    unittest.main()
