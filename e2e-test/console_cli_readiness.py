# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Continuous negative readiness evidence during the DiskIO outage."""

import json
from pathlib import Path
import sys
import time


# What the outage may take to be exercised and observed; no step waits it out.
BUDGET_SECONDS = 60


def check_unavailable(values, endpoints):
    assert type(endpoints) is int and endpoints > 0, endpoints
    assert len(values) == endpoints, values
    for value in values:
        assert value.get("ready") is False and value.get("live") is True, value
        observation = value.get("observation", {})
        generation = observation.get("generation")
        checked = observation.get("checked_at_unix_ms")
        age = observation.get("age_ms")
        assert type(generation) is int and generation > 0, value
        assert type(checked) is int and checked > 0, value
        assert type(age) is int and age >= 0, value
        assert observation.get("max_age_ms") == 3000, value
        assert isinstance(value.get("details", {}).get("chunks"), str), value
        assert value["details"]["chunks"], value
        state = observation.get("state")
        if state == "current":
            assert age <= 3000 and value.get("chunks") == "unavailable", value
            assert "chunks" in value.get("reasons", []), value
        else:
            # age_ms truncates Duration, so an expired check may display 3000.
            assert state == "expired" and age >= 3000, value
            assert value.get("chunks") == "unknown", value
            assert "observation-expired" in value.get("reasons", []), value


def check_progress(history, endpoints):
    assert history, "No outage observations were retained"
    for sample in history:
        check_unavailable(sample["responses"], endpoints)
    for endpoint in range(endpoints):
        previous = None
        generations = set()
        for sample in history:
            observation = sample["responses"][endpoint]["observation"]
            current = (observation["generation"], observation["checked_at_unix_ms"])
            if previous is not None:
                assert current[0] >= previous[0], (endpoint, previous, current)
                if current[0] == previous[0]:
                    assert current[1] == previous[1], (endpoint, previous, current)
                else:
                    assert current[1] > previous[1], (endpoint, previous, current)
            generations.add(current[0])
            previous = current
        assert len(generations) >= 3, ("Sampler did not advance twice", endpoint, history)


def unavailable(values, endpoints):
    try:
        check_unavailable(values, endpoints)
    except (AssertionError, AttributeError, KeyError, TypeError):
        return False
    return True


def advanced_twice(history, endpoints):
    return all(len({sample["responses"][endpoint]["observation"]["generation"] for sample in history}) >= 3
               for endpoint in range(endpoints))


def observe_unavailable(artifacts, snapshot, endpoints, exercised):
    """Hold the outage until its fault was exercised and readiness stayed negative.

    The outage has to last until `exercised()` reports the outcome the fault
    exists for. The record starts with the first sample taken after that in
    which every endpoint is unavailable; from there every sample must be,
    until the sampler of each endpoint has advanced twice.
    """
    started = time.monotonic()
    deadline = started + BUDGET_SECONDS
    history, before, exercised_after, failure = [], None, None, None
    try:
        while not (history and advanced_twice(history, endpoints)):
            if exercised_after is None and exercised():
                exercised_after = time.monotonic() - started
            sample = {"started_at_unix_ms": time.time_ns() // 1_000_000,
                      "elapsed_seconds": time.monotonic() - started,
                      "responses": snapshot()}
            sample["finished_at_unix_ms"] = time.time_ns() // 1_000_000
            if history or (exercised_after is not None and unavailable(sample["responses"], endpoints)):
                history.append(sample)
                check_unavailable(sample["responses"], endpoints)
            else:
                before = sample
            assert time.monotonic() < deadline, (
                "The outage did not show its fault and two sampler advances within its budget",
                exercised_after, history[-1] if history else before)
            time.sleep(0.25)
        check_progress(history, endpoints)
    except BaseException as error:
        failure = repr(error)
        raise
    finally:
        report = {"budget_seconds": BUDGET_SECONDS,
                  "exercised_after_seconds": exercised_after,
                  "elapsed_seconds": time.monotonic() - started,
                  "failure": failure, "last_sample_before_the_record": before, "samples": history}
        try:
            (Path(artifacts) / "access-health-paused-history.json").write_text(
                json.dumps(report, indent=2))
        except OSError as error:
            if failure is None:
                raise
            print(f"Secondary readiness history write error: {error}", file=sys.stderr, flush=True)
