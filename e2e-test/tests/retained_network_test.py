# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Process exit keeps its endpoint reachable and cleanup respects namespace ownership."""

import json
import tempfile
import unittest
from unittest.mock import Mock

from allocation import create_network, start_node
from fixture import Cluster, LABEL
from scenarios import Case, case_resources


class RetainedNetworkTest(unittest.TestCase):
    def test_shared_namespace_rejects_foreign_owner_image_and_address_before_start(self):
        for label, image, address in (("foreign", "release-image", "10.20.30.4"),
                                      ("owned", "other-image", "10.20.30.4"),
                                      ("owned", "release-image", "10.20.30.5")):
            with tempfile.TemporaryDirectory() as directory:
                cluster = Cluster("release-image", directory)
                cluster.servers.append("existing")
                info = {"Image": image, "Config": {"Labels": {LABEL: cluster.run_id if label == "owned" else label}},
                        "NetworkSettings": {"Networks": {cluster.run_id: {"IPAddress": address}}}}
                cluster.command = Mock(return_value=json.dumps([info]))
                with self.assertRaisesRegex(ValueError, "shared namespace ownership"):
                    start_node(cluster, 1, None, (), "10.20.30.4", network_container="existing")
                cluster.command.assert_called_once_with("inspect", "existing")
                self.assertEqual(cluster.servers, ["existing"])

    def test_a_subnet_another_network_holds_is_replaced_by_the_next_bytes_of_the_run_id(self):
        overlap = RuntimeError("docker network create: Error response from daemon: invalid pool request: "
                               "Pool overlaps with other one on this address space")
        with tempfile.TemporaryDirectory() as directory:
            cluster = Cluster("release-image", directory)
            cluster.run_id = "crowdb-e2e-0a0b0c0d-0e0f-4a1b-8c2d-3e4f50617283"
            cluster.advertise = True
            cluster.command = Mock(side_effect=[overlap, overlap, cluster.run_id])
            self.assertEqual(str(create_network(cluster)), "10.14.15.0/24")
            self.assertEqual([call.args[call.args.index("--subnet") + 1] for call in cluster.command.call_args_list],
                             ["10.10.11.0/24", "10.12.13.0/24", "10.14.15.0/24"])
            self.assertTrue(all(call.args[-1] == cluster.run_id for call in cluster.command.call_args_list))

            # Any other failure is the caller's, and so is an overlap on every candidate.
            cluster.command = Mock(side_effect=RuntimeError("daemon unavailable"))
            with self.assertRaisesRegex(RuntimeError, "daemon unavailable"):
                create_network(cluster)
            cluster.command.assert_called_once()
            cluster.command = Mock(side_effect=overlap)
            with self.assertRaisesRegex(RuntimeError, "Pool overlaps"):
                create_network(cluster)
            self.assertEqual(cluster.command.call_count, 8)

            # A fixture that does not advertise addresses lets the daemon choose.
            cluster.advertise = False
            cluster.command = Mock(return_value=cluster.run_id)
            self.assertIsNone(create_network(cluster))
            self.assertNotIn("--subnet", cluster.command.call_args.args)

    def test_storage_budget_includes_namespace_owners(self):
        self.assertEqual(case_resources(Case("chunk-client.reader", "reader", chunkdb_storage=True,
                                            diskio_process_exit=True), 0.5),
                         (1.5, 6240))
        self.assertEqual(case_resources(Case("iceberg.files", "files"), 0.5), (1.5, 7680))
        self.assertEqual(case_resources(Case("kv.management", "kv"), 0.5), (1.5, 1024))
        cpu, memory = case_resources(Case("s3.nodes", "joint", s3_node_fault=True), 0.2)
        self.assertAlmostEqual(cpu, 1.5)
        self.assertEqual(memory, 7872)
        # Five voters and a console node at 768 MiB each, the host client, and five retained networks.
        cpu, memory = case_resources(Case("console.web.wal", "unreachable",
                                         stores=(0,) * 5, preserve_network=True), 0.25)
        self.assertAlmostEqual(cpu, 1.5)
        self.assertEqual(memory, 5200)

    def test_server_uses_retained_namespace_and_cleanup_removes_it_last(self):
        with tempfile.TemporaryDirectory() as directory:
            calls = []
            cluster = Cluster("release-image", directory)
            address = "10.20.30.4"
            server = cluster.run_id + "-node5"
            owner = server + "-network"
            resources = set()

            def command(*args):
                calls.append(args)
                if args[0] == "run":
                    resources.add(args[args.index("--name") + 1])
                if args[0] == "inspect":
                    info = {"Id": "owned-network-id", "HostConfig": {"NetworkMode": "container:owned-network-id"},
                            "NetworkSettings": {"Networks": {cluster.run_id: {"IPAddress": address}}}}
                    return json.dumps([info])
                if args[:2] == ("container", "ls"):
                    self.assertIn(f"label={LABEL}={cluster.run_id}", args)
                    return "\n".join(resources)
                if args[:2] == ("container", "rm"):
                    if args[-1] == owner:
                        self.assertNotIn(server, resources)
                    resources.remove(args[-1])
                return ""

            cluster.command = command
            self.assertEqual(start_node(cluster, 5, None, ("server", "diskio"), address,
                                        preserve_network=True), address)
            self.assertEqual(cluster.servers, [server])
            for call in (calls[0], calls[2]):
                self.assertNotIn("--cpus", call)
                self.assertEqual(call[call.index("--cpu-shares") + 1], "1024")
                self.assertIn("TOKIO_WORKER_THREADS=1", call)
            self.assertIn("release-image", calls[0])
            self.assertIn("container:" + owner, calls[2])
            self.assertNotIn("--ip", calls[2])
            cluster.close()
            self.assertEqual(resources, set())

    def test_invalid_retention_is_rejected_before_allocating(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = Cluster("image", directory, lambda *_: self.fail("allocation is forbidden"))
            for address, running in ((None, True), ("10.20.30.4", False)):
                with self.assertRaises(ValueError):
                    start_node(cluster, 0, None, (), address, running=running, preserve_network=True)
            self.assertEqual(cluster.containers, [])
