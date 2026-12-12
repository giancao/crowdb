# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.

import contextlib
import io
import json
import sys
import unittest
from unittest.mock import patch

import run


class SelectionTest(unittest.TestCase):
    def invoke(self, *arguments):
        output = io.StringIO()
        with patch.object(sys, "argv", ["run.py", *arguments]), \
                patch.object(run, "docker") as docker, contextlib.redirect_stdout(output), \
                contextlib.redirect_stderr(output):
            try:
                run.main()
            finally:
                docker.assert_not_called()
        return output.getvalue()

    def test_manual_tpc_is_explicit_and_missing_client_fails_before_servers(self):
        required = json.loads(self.invoke("--list", "--layer", "iceberg"))
        self.assertTrue(all(case["scope"] != "iceberg.manual.tpc" for case in required))
        manual = json.loads(self.invoke("--list", "--scope", "iceberg.manual.tpc"))
        self.assertEqual([case["case"] for case in manual], ["access_iceberg::tpc::parallel_loader_stress"])
        with patch("run.Path.is_file", return_value=False), self.assertRaises(SystemExit):
            self.invoke("--scope", "iceberg.manual.tpc")

    def test_list_selects_exact_scope_and_case_without_runtime_prerequisites(self):
        cases = json.loads(self.invoke("--list", "--scope", "kv.group0"))
        self.assertEqual(len(cases), 8)
        self.assertTrue(all(case["scope"] == "kv.group0" for case in cases))
        selected = json.loads(self.invoke("--list", "--case", cases[0]["case"]))
        self.assertEqual(selected, [cases[0]])

    def test_missing_case_wrong_scope_and_single_case_isolation_fail_before_allocation(self):
        case = "kv::bootstrap::custom_replica"
        for arguments in (("--case", "missing"), ("--scope", "kv.routing", "--case", case),
                          ("--require-isolation", "--case", case),
                          ("--require-isolation", "--scope", "kv.client"),
                          ("--require-isolation", "--scope", "kv.metadata")):
            with self.assertRaises(SystemExit) as raised:
                self.invoke(*arguments)
            self.assertEqual(raised.exception.code, 2)

    def test_console_operations_combines_host_client_scopes(self):
        cases = json.loads(self.invoke("--list", "--scope", "console.operations"))
        self.assertEqual(len(cases), 169)
        self.assertEqual(sum(case["scope"] == "console.managed" for case in cases), 2)
        exact = json.loads(self.invoke("--list", "--scope", "console.operations", "--case", cases[0]["case"]))
        self.assertEqual(exact, [cases[0]])

    def test_partition_cli_covers_complete_domains_and_rejects_narrowing(self):
        from ci_partitions import PARTITIONS
        for domain, partitions in PARTITIONS.items():
            expected = json.loads(self.invoke("--list", "--layer", domain))
            actual = []
            for partition in partitions:
                actual.extend(json.loads(self.invoke("--list", "--layer", domain,
                                                     "--partition", partition)))
            self.assertEqual(sorted(actual, key=lambda case: case["case"]),
                             sorted(expected, key=lambda case: case["case"]))
        for arguments in (("--layer", "s3"), ("--profile", "host"),
                          ("--layer", "console", "--scope", "console.cli"),
                          ("--layer", "console", "--case", "missing"),
                          ("--layer", "iceberg")):
            with self.assertRaises(SystemExit) as raised:
                self.invoke("--partition", "console-api", *arguments)
            self.assertEqual(raised.exception.code, 2)

    def test_cli_container_replay_reserves_its_nodes_and_host_client(self):
        from scenarios import CONSOLE_OPERATION_CASES, case_nodes, case_resources
        cases = [case for case in CONSOLE_OPERATION_CASES if case.cli_replay]
        self.assertEqual({case.cli_replay for case in cases}, {"bound", "storage", "terminal-writer", "attachment", "observation", "hardware", "logical", "data", "disk", "chunk", "unreachable", "readable-install", "web-controls", "recorded-install", "group-deletion", "healthy-migration", "frozen-leader", "stopped-follower", "group-zero-survivor"})
        for case in cases:
            count, memory = (4, 3584) if case.cli_replay in ("unreachable", "readable-install", "web-controls", "recorded-install", "group-deletion", "healthy-migration", "frozen-leader", "stopped-follower", "group-zero-survivor") else (3, 6656)
            self.assertEqual(case_nodes(case), count)
            self.assertEqual(case_resources(case, 0.25), (1.5, memory))
            self.assertEqual(case_resources(case, 2), (1.5, memory))

    def test_remote_browser_flows_reserve_each_server_node_and_host_client(self):
        from scenarios import CONSOLE_OPERATION_CASES, case_nodes, case_resources
        cases = [case for case in CONSOLE_OPERATION_CASES if case.native_browser]
        self.assertEqual(len(cases), 12)
        for case in cases:
            count = 6 if case.scope == "console.native.browser.six-node" else 4 if case.scope == "console.native.browser.shell" else 5 if case.name.endswith("independent_subsets") else 3
            self.assertEqual(case_nodes(case), count)
            self.assertEqual(case_resources(case, 0.25), (1.5, count * 2048 + 512))
            self.assertEqual(case_resources(case, 2), (1.5, count * 2048 + 512))

    def test_client_and_metadata_scopes_expose_their_named_flows(self):
        for scope, count in (("kv.client", 6), ("kv.metadata", 13)):
            cases = json.loads(self.invoke("--list", "--scope", scope))
            self.assertEqual(len(cases), count)
            self.assertTrue(all(case["scope"] == scope for case in cases))
            if scope == "kv.metadata":
                self.assertIn("kv::hash_slot_map_recovery::interrupted_large_bootstrap_resumes_after_crash",
                              [case["case"] for case in cases])

    def test_layers_select_only_their_domains_and_count_dependencies(self):
        diskdb = json.loads(self.invoke("--list", "--layer", "diskdb"))
        self.assertEqual(len(diskdb), 6)
        self.assertTrue(all(case["scope"].startswith("diskdb.") and case["nodes"] == (3 if case["scope"] == "diskdb.rebalance" else 2)
                            for case in diskdb))
        dataset = json.loads(self.invoke("--list", "--layer", "dataset"))
        self.assertCountEqual([case["scope"] for case in dataset],
                              ["dataset.http"] * 6 + ["dataset.sdk"] * 2)
        self.assertTrue(all(case["nodes"] == 13 for case in dataset))
        console = json.loads(self.invoke("--list", "--layer", "console"))
        self.assertEqual(len(console), 169)
        wal_nodes = {"the_isolated_leader_loses_its_lease_and_is_removed": 4, "remove_leader_from_five_node_group_elects_new_leader": 6,
                     "quorum_grows_and_shrinks_while_the_group_is_written": 6,
                     "group_zero_recovers_and_expires_the_frozen_leader": 4,
                     "group_zero_loses_and_gains_a_member": 5,
                     "the_leader_of_group_zero_is_removed": 5,
                     "an_operation_goes_on_without_the_console_that_submitted_it": 4,
                     "an_addition_is_completed_when_the_leader_of_group_zero_stops": 6,
                     "an_addition_waits_for_group_zero_and_its_group_does_not": 6,
                     "a_member_whose_node_stopped_is_removed_and_the_group_gets_another": 5,
                     "a_change_that_waits_for_a_frozen_node_is_completed_without_it": 5,
                     "a_frozen_staying_or_removed_member_returns_or_is_removed_without_its_node": 5,
                     "remove_unreachable_leader_retains_group0_membership": 6, "replica_add_remove_wires_peers_bidirectionally": 3, "deleting_a_kv_server_deletes_its_replicas_within_what_their_groups_tolerate": 4, "damaged_replica_is_reported_and_replaced": 4, "damaged_replica_is_replaced_while_the_group_is_written": 4, "damaged_replica_is_deleted_and_a_replica_added_back": 4, "add_replica_finishes_a_replacement_stopped_after_its_first_step": 4, "add_replica_completes_while_the_group_is_written": 4, "a_replica_left_catching_up_is_deleted_and_its_node_gets_a_replica": 3, "an_addition_that_fails_after_it_started_is_reported_by_the_group": 4, "restart_3node_1group": 4, "restart_5node_1group": 6,
                     "restart_5node_2group": 6, "restart_6node_2group_overlap": 7, "restart_1node_1group": 2,
                     "a_node_admitted_after_bootstrap_is_reached_at_its_own_kv_ports": 2}
        for case in console:
            if case["case"] == "console::cli_container::pending_free_accounting":
                self.assertEqual(case["nodes"], 1)
            elif case["case"] in (
                "console::cli_container::unreachable_member",
                "console::cli_container::recorded_install",
                "console::cli_container::web_operation_controls",
                "console::cli_container::group_deletion",
                "console::cli_container::group_zero_survivor",
                "console::cli_container::readable_group_zero_install",
                "console::cli_container::healthy_migration",
                "console::cli_container::frozen_system_leader",
                "console::cli_container::stopped_system_follower",
            ):
                self.assertEqual(case["nodes"], 4)
            elif case["scope"] == "console.bootstrap":
                self.assertEqual(case["nodes"], 1)
            elif case["scope"] == "console.hardware":
                self.assertEqual(case["nodes"], 3 if case["case"].endswith("committed_rack_survives_a_lost_conditional_write_response") else 1)
            elif case["scope"] == "console.native.browser.six-node":
                self.assertEqual(case["nodes"], 6)
            elif case["case"].endswith("independent_subsets"):
                self.assertEqual(case["nodes"], 5)
            elif case["scope"] == "console.web.wal":
                self.assertEqual(case["nodes"], wal_nodes[case["case"].rsplit("::", 1)[-1]])
            elif case["case"] == "console::browser_inspector::activity":
                self.assertEqual(case["nodes"], 2)
            else:
                self.assertEqual(case["nodes"], 4 if case["scope"] in ("console.native.browser.shell", "console.web.catalog", "console.web.hash-slots")
                                 else 1 if case["scope"] == "console.web.node"
                                 else 2 if case["scope"] == "console.browser.discovery"
                                 else 1 if case["scope"] in ("console.managed", "console.browser.shell", "console.browser.registry", "console.browser.kv", "console.browser.canvas", "console.browser.inspector", "console.clients") else 3)
        iceberg = json.loads(self.invoke("--list", "--layer", "iceberg"))
        self.assertEqual(len(iceberg), 38)
        gc = [case for case in iceberg if case["scope"] == "iceberg.gc"]
        self.assertEqual(len(gc), 7)
        self.assertIn("access_iceberg::gc::convergence::expired_inline_backlog_completes_with_foreground_progress",
                      [case["case"] for case in gc])
        self.assertIn("access_iceberg::gc::notifications::mixed_external_and_tree_notifications_complete_without_reclaiming_live_ranges",
                      [case["case"] for case in gc])
        self.assertIn("access_iceberg::gc::notifications::matrix::restarted_cleaners_finish_large_and_sparse_backlogs_beside_an_invalid_catalog",
                      [case["case"] for case in gc])
        self.assertTrue(all(case["scope"].startswith("iceberg.") and case["nodes"] == 14
                            for case in iceberg))
        kv = json.loads(self.invoke("--list", "--layer", "kv"))
        self.assertTrue(all(case["scope"].startswith("kv.") for case in kv))
        with self.assertRaises(SystemExit):
            self.invoke("--layer", "kv", "--case", diskdb[0]["case"])
        with self.assertRaises(SystemExit):
            self.invoke("--layer", "diskdb", "--require-isolation")

    def test_native_file_recoveries_keep_independent_default_client_deadlines(self):
        from scenarios import select_cases
        cases = [case for case in select_cases("iceberg", "all", None, "iceberg-core")
                 if case.iceberg_native_files]
        self.assertEqual({case.name for case in cases}, {
            "access_iceberg::native_files::native_file_tree_publication_and_ranges_survive_catalog_storage_restart",
            "access_iceberg::native_files::native_file_abandoned_attempts_and_intents_survive_catalog_storage_restart",
            "access_iceberg::native_files::multipart::native_file_multipart_progress_and_bytes_survive_catalog_storage_restart",
        })
        self.assertTrue(all(case.client_timeout == 120 for case in cases))


class CaseResourcesTest(unittest.TestCase):
    def test_full_managed_node_reserves_its_services_and_host_client(self):
        from scenarios import CONSOLE_OPERATION_CASES, case_nodes, case_resources
        for case in (case for case in CONSOLE_OPERATION_CASES if case.console_browser):
            self.assertEqual(case_nodes(case), 1)
            self.assertEqual(case_resources(case, 0.25), (1.5, 2560))
            self.assertEqual(case_resources(case, 3), (1.5, 2560))

    def test_gc_matrix_alone_enables_the_independent_invalid_catalog(self):
        from scenarios import ICEBERG_CASES
        selected = [case for case in ICEBERG_CASES if case.name.endswith("restarted_cleaners_finish_large_and_sparse_backlogs_beside_an_invalid_catalog")]
        self.assertEqual(len(selected), 1)
        case = selected[0]
        self.assertTrue(case.iceberg_gc)
        self.assertEqual(case.iceberg_gc_page_items, 1)
        self.assertIsNone(case.iceberg_gc_interval_ms)
        self.assertEqual(case.iceberg_gc_catalogs, ("01010101010101010101010101010101",))
        self.assertEqual(case.client_timeout, 900)
        self.assertTrue(all(not other.iceberg_gc_catalogs for other in ICEBERG_CASES if other != case))

    def test_gc_convergence_uses_production_pagination_and_keeps_single_item_cases(self):
        from scenarios import ICEBERG_CASES
        convergence = next(case for case in ICEBERG_CASES if "::gc::convergence::" in case.name)
        self.assertTrue(convergence.iceberg_gc)
        self.assertIsNone(convergence.iceberg_gc_page_items)
        self.assertIsNone(convergence.iceberg_gc_interval_ms)
        self.assertEqual(convergence.chunk_kv_replay_budget_bytes, 1 << 30)
        self.assertTrue(all(case.chunk_kv_replay_budget_bytes is None for case in ICEBERG_CASES if case != convergence))
        self.assertEqual(convergence.client_timeout, 3600)
        one_item = [case for case in ICEBERG_CASES
                    if "::gc::foreground::" in case.name or "::gc::notifications::" in case.name]
        self.assertEqual(len(one_item), 3)
        self.assertTrue(all(case.iceberg_gc_page_items == 1 for case in one_item))
