# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Order fixtures by how long their cases took in earlier runs.

The fixtures of a browser batch are kept until its slowest client has ended,
so a batch costs what its slowest case costs. Slow cases put into the same
batches leave fewer fixtures waiting. The times come from the artifacts of
earlier runs; where there are none, the cases keep their order.
"""

import json
from pathlib import Path


def previous_seconds(runs_root, current=None, runs=20):
    """The own time of every case that passed in one of the last `runs` runs.

    A case's own time is its fixture's start plus its client phases, from the
    newest run that holds it. `current` is the run that is being recorded now.
    """
    def modified(path):
        try:
            return path.stat().st_mtime
        except OSError:
            return 0

    current = None if current is None else Path(current)
    earlier = [path for path in Path(runs_root).glob("run-*") if path.is_dir() and path != current]
    seconds = {}
    for run in sorted(earlier, key=modified, reverse=True)[:runs]:
        for case_file in run.glob("*/case.json"):
            try:
                name = json.loads(case_file.read_text())["case"]
                if name in seconds:
                    continue
                timing = json.loads((case_file.parent / "timing.json").read_text())
                if timing.get("status") != "pass":
                    continue
                clients = sum(json.loads(path.read_text()).get("seconds", 0)
                              for path in case_file.parent.glob("client-*.json"))
                seconds[name] = timing["start"] + clients
            except (OSError, ValueError, KeyError, TypeError):
                continue
    return seconds


def longest_first(cases, seconds):
    """The cases with the slowest first; those without a time follow in their order."""
    return sorted(cases, key=lambda case: -seconds.get(case.name, 0))
