# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Bounded host browser batches with stable owned container networks."""

import concurrent.futures
import sys
from fixture_result import CaseNotExecuted
from resource_dispatch import resource_batches


class BatchFixture:
    """Retain each client's failure until its own deferred lifecycle teardown."""
    def __init__(self, cluster, case_name, errors):
        self.cluster = cluster
        self.case_name = getattr(cluster, 'case_name', case_name)
        self.errors = errors
        self.failure = None

    def __enter__(self):
        return self.cluster.__enter__()

    def __exit__(self, kind, error, traceback):
        if self.failure is not None:
            error = self.failure
            kind, traceback = type(error), error.__traceback__
        try:
            return self.cluster.__exit__(kind, error, traceback)
        except Exception as cleanup_error:
            # An unwind error belongs to this fixture, not the next peer.
            self.errors.append(cleanup_error)
            return False


def _together(slots, actions):
    """Run the actions of one batch at once and return each one's outcome in order."""
    if not actions:
        return []
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(slots, len(actions))) as pool:
        futures = [pool.submit(action) for action in actions]
    outcomes = []
    for future in futures:
        try:
            outcomes.append((future.result(), None))
        except BaseException as error:
            outcomes.append((None, error))
    return outcomes


def _enter_fixtures(owners, errors, slots):
    """Start the fixtures of one batch at once and return the ones that started.

    No client of the batch runs yet, so the bridges the fixtures create
    disturb no browser. When one fixture fails to start, the batch has no
    client: the fixtures that did start are marked as not executed.
    """
    outcomes = _together(slots, [owner.__enter__ for owner in owners])
    started = [(owner, cluster) for owner, (cluster, error) in zip(owners, outcomes) if error is None]
    failed = [(owner, error) for owner, (_, error) in zip(owners, outcomes) if error is not None]
    for _, error in failed:
        # Keep startup first even when peer cleanup also fails.
        if isinstance(error, Exception):
            errors.append(error)
    if failed:
        for owner, _ in started:
            owner.failure = CaseNotExecuted(failed[0][0].case_name)
    return started, [error for _, error in failed]


def _exit_fixtures(owners, slots, interruption):
    """Tear the fixtures of one batch down at once, after its last client ended."""
    kind, error, traceback = interruption
    _together(slots, [lambda owner=owner: owner.__exit__(kind, error, traceback) for owner in owners])


def run_browser_batches(cases, slots, prepare, execute, fail_fast=False,
                        resources=lambda _: (0, 0), budget=(float("inf"), float("inf"))):
    errors = []
    for batch in resource_batches(cases, slots, resources, budget):
        # Docker bridge creation/removal must finish before browser requests.
        # Start every fixture of this bounded batch before its first client and
        # keep all of them until every client has ended.
        started = []
        try:
            try:
                owners = [BatchFixture(prepare(case), getattr(case, 'name', str(case)), errors)
                          for case in batch]
                started, failed = _enter_fixtures(owners, errors, slots)
                for error in failed:
                    if not isinstance(error, Exception):
                        raise error
                if not failed:
                    with concurrent.futures.ThreadPoolExecutor(max_workers=slots) as pool:
                        futures = {pool.submit(execute, case, cluster): owner
                                   for case, (owner, cluster) in zip(batch, started)}
                        for future in concurrent.futures.as_completed(futures):
                            try:
                                future.result()
                            except Exception as error:
                                futures[future].failure = error
                                errors.append(error)
            finally:
                _exit_fixtures([owner for owner, _ in started], slots, sys.exc_info())
        except Exception as error:
            if not any(error is previous for previous in errors):
                errors.append(error)
        if fail_fast and errors:
            break
    return errors
