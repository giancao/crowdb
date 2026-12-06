# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.

import threading
import unittest
from browser_batch import run_browser_batches


class BrowserBatchTest(unittest.TestCase):
    def fixture(self, case):
        owner = self

        class Fixture:
            def __enter__(self):
                owner.events.append(('start', case))
                if case == owner.start_failure:
                    raise ValueError('startup rejected')
                owner.active.add(case)
                return self

            def __exit__(self, kind, error, traceback):
                owner.events.append(('close', case))
                owner.failures[case] = error
                owner.active.remove(case)
                if case == owner.cleanup_failure:
                    raise RuntimeError('cleanup rejected')

        return Fixture()

    def setUp(self):
        self.events = []
        self.active = set()
        self.start_failure = None
        self.cleanup_failure = None
        self.failures = {}

    def test_clients_share_stable_bounded_batch_and_teardown_precedes_next_batch(self):
        def execute(case, fixture):
            self.assertEqual(self.active, {0, 1} if case < 2 else {2})
            self.events.append(('client', case))

        self.assertEqual(run_browser_batches([0, 1, 2], 2, self.fixture, execute), [])
        self.assertEqual(sorted(self.events[:2]), [('start', 0), ('start', 1)])
        self.assertLess(self.events.index(('client', 0)), self.events.index(('close', 1)))
        self.assertLess(self.events.index(('client', 1)), self.events.index(('close', 1)))
        self.assertLess(self.events.index(('close', 0)), self.events.index(('start', 2)))
        self.assertEqual(self.active, set())

    def test_client_failure_collects_other_result_and_closes_both_fixtures(self):
        def execute(case, fixture):
            self.events.append(('client', case))
            if case == 0:
                raise ValueError('browser failed')

        errors = run_browser_batches([0, 1], 2, self.fixture, execute)
        self.assertEqual([str(error) for error in errors], ['browser failed'])
        self.assertIn(('client', 1), self.events)
        self.assertEqual(self.active, set())
        self.assertEqual(str(self.failures[0]), 'browser failed')
        self.assertIsNone(self.failures[1])

    def test_partial_startup_closes_started_peer_without_dispatching_clients(self):
        self.start_failure = 1
        errors = run_browser_batches([0, 1], 2, self.fixture,
                                     lambda *_: self.fail('partial batch dispatched'))
        self.assertEqual([str(error) for error in errors], ['startup rejected'])
        self.assertEqual(sorted(self.events[:2]), [('start', 0), ('start', 1)])
        self.assertEqual(self.events[2:], [('close', 0)])
        self.assertEqual(self.active, set())
        self.assertEqual(str(self.failures[0]),
                         'browser client not executed: batch startup failed in 1')

    def test_cleanup_failure_is_not_attributed_to_a_successful_peer(self):
        self.cleanup_failure = 1
        errors = run_browser_batches([0, 1], 2, self.fixture, lambda *_: None)
        self.assertEqual([str(error) for error in errors], ['cleanup rejected'])
        self.assertEqual(sorted(self.events[-2:]), [('close', 0), ('close', 1)])
        self.assertEqual(self.active, set())
        self.assertIsNone(self.failures[0])
        self.assertIsNone(self.failures[1])

    def test_fail_fast_closes_current_batch_before_skipping_later_fixtures(self):
        def execute(case, fixture):
            if case == 0:
                raise ValueError('browser failed')

        errors = run_browser_batches([0, 1], 1, self.fixture, execute, fail_fast=True)
        self.assertEqual([str(error) for error in errors], ['browser failed'])
        self.assertEqual(self.events, [('start', 0), ('close', 0)])
        self.assertEqual(self.active, set())

    def test_fail_fast_startup_closes_peer_before_skipping_later_batch(self):
        self.start_failure = 1
        errors = run_browser_batches([0, 1, 2], 2, self.fixture,
                                     lambda *_: self.fail('client was dispatched'), fail_fast=True)
        self.assertEqual([str(error) for error in errors], ['startup rejected'])
        self.assertEqual(sorted(self.events[:2]), [('start', 0), ('start', 1)])
        self.assertEqual(self.events[2:], [('close', 0)])
        self.assertEqual(self.active, set())

    def test_the_fixtures_of_a_batch_start_together_and_are_torn_down_together(self):
        # Each side waits for its peer: one after the other would never meet.
        starting, closing = threading.Barrier(3), threading.Barrier(3)
        owner = self

        class Fixture:
            def __init__(self, case):
                self.case = case

            def __enter__(self):
                starting.wait(timeout=5)
                owner.events.append(('start', self.case))
                return self

            def __exit__(self, kind, error, traceback):
                owner.events.append(('closing', self.case))
                closing.wait(timeout=5)

        def execute(case, fixture):
            self.assertEqual(sum(1 for event in self.events if event[0] == 'start'), 3)
            self.assertFalse(any(event[0] == 'closing' for event in self.events))
            self.events.append(('client', case))

        self.assertEqual(run_browser_batches([0, 1, 2], 3, Fixture, execute), [])
        self.assertEqual(sorted(self.events[:3]), [('start', 0), ('start', 1), ('start', 2)])
        self.assertEqual(sorted(self.events[3:6]), [('client', 0), ('client', 1), ('client', 2)])
        self.assertEqual(sorted(self.events[6:]), [('closing', 0), ('closing', 1), ('closing', 2)])

    def test_a_peer_that_started_is_torn_down_when_several_others_fail_to_start(self):
        owner = self

        class Fixture:
            def __init__(self, case):
                self.case = case

            def __enter__(self):
                if self.case:
                    raise ValueError(f'startup {self.case} rejected')
                owner.events.append(('start', self.case))
                return self

            def __exit__(self, kind, error, traceback):
                owner.events.append(('close', self.case, str(error)))

        errors = run_browser_batches([0, 1, 2], 3, Fixture, lambda *_: self.fail('client was dispatched'))
        self.assertEqual([str(error) for error in errors], ['startup 1 rejected', 'startup 2 rejected'])
        self.assertEqual(self.events, [('start', 0),
                                       ('close', 0, 'browser client not executed: batch startup failed in 1')])

    def test_large_fixture_does_not_serialize_later_small_browser_batches(self):
        def execute(case, fixture):
            self.assertEqual(self.active, {0} if case == 0 else {1, 2})
            self.events.append(('client', case))

        errors = run_browser_batches([0, 1, 2], 2, self.fixture, execute,
                                     resources=lambda case: (1.5, 12800 if case == 0 else 6656),
                                     budget=(4, 15989))
        self.assertEqual(errors, [])
        self.assertLess(self.events.index(('close', 0)), self.events.index(('start', 1)))
        self.assertLess(self.events.index(('start', 2)), self.events.index(('client', 1)))
        self.assertLess(self.events.index(('client', 2)), self.events.index(('close', 1)))
        self.assertEqual(self.active, set())
