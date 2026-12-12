# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Readiness must distinguish retained registrations from the current boot."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, call, patch

from chunkdb_fixture import ChunkdbCluster, ChunkdbStorageCluster
from chunk_kv_fixture import ChunkKvCluster
from access_iceberg_fixture import AccessIcebergCluster, access_config
from access_dataset_fixture import AccessDatasetCluster
from s3_node_fixture import S3NodeCluster
from s3_recovery import run_recovery


class StorageReadinessTest(unittest.TestCase):
    def test_initial_storage_launch_publishes_its_freshness_boundary_first(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = ChunkdbStorageCluster("image", directory, "bundle")
            cluster.addresses = ["10.20.30.2"] * 5
            cluster.origins = ["http://10.20.30.2:7000"]

            def launch(*args, **_kwargs):
                self.assertEqual((cluster.artifacts / "storage-started-at-ms").read_text(), "2000")
                return args[4]

            with patch.object(ChunkdbCluster, "start"), patch.object(cluster, "client"), \
                 patch("chunkdb_fixture.wait"), patch("chunkdb_fixture.start_node", side_effect=launch), \
                 patch("chunkdb_fixture.time.time_ns", return_value=2_000_000_000):
                cluster.start()

    def test_restart_replaces_the_boundary_after_metadata_recovery_before_diskio_start(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = ChunkdbStorageCluster("image", directory, "bundle")
            cluster.servers = [f"node{index}" for index in range(11)]
            marker = cluster.artifacts / "storage-started-at-ms"
            marker.write_text("1000")
            starts = []

            def command(*args):
                if args[0] == "start":
                    self.assertEqual(marker.read_text(), "2000")
                    starts.append(args[1])

            def metadata_restart():
                self.assertEqual(marker.read_text(), "1000")

            cluster.command = command
            with patch.object(ChunkdbCluster, "crash_restart", side_effect=metadata_restart), \
                 patch.object(cluster, "client") as ready, \
                 patch("chunkdb_fixture.time.time_ns", return_value=2_000_000_000):
                cluster.crash_restart()
            self.assertEqual(starts, cluster.servers[5:11])
            ready.assert_called_once_with("bundle", "storage-ready-recovered", "chunkdb::io::ready")

    def test_three_node_consumers_start_after_storage_ownership_is_ready(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = S3NodeCluster("image", directory, "bundle")
            cluster.addresses = [f"10.20.30.{index + 2}" for index in range(14)]
            events = []
            cluster.client = lambda _bundle, phase, _case: events.append(phase)
            cluster.diskdb = lambda node: events.append(("diskdb", node))
            cluster.diskio = lambda node: events.append(("diskio", node))
            cluster.chunkdb = lambda node: events.append(("chunkdb", node))
            cluster.chunk_kv = lambda: events.append("chunk-kv")
            cluster.access = lambda: events.append("access")
            with patch("s3_node_fixture.Cluster.start"):
                cluster.start()
            self.assertEqual(events, ["seed",
                *(("diskdb", node) for node in range(3)),
                "storage-seed",
                *(("diskio", node) for node in range(3)),
                "storage-ready",
                *(("chunkdb", node) for node in range(3)),
                "chunk-kv", "access"])

    def test_three_node_service_indexes_survive_dependency_ordered_launch(self):
        from allocation import node_data
        with tempfile.TemporaryDirectory() as directory:
            cluster = S3NodeCluster("image", directory, "bundle")
            base = "10.20.30."
            def start_metadata():
                cluster.addresses = [base + str(index + 2) for index in range(3)]
                for index in range(3):
                    node_data(cluster, index)
                    cluster.servers.append(f"{cluster.run_id}-node{index}")
            def launch(_cluster, index, data, arguments, address, **_kwargs):
                cluster.servers.append(f"{cluster.run_id}-node{index}")
                return address
            def ready(_bundle, phase, _case):
                if phase == "seed":
                    self.assertEqual(cluster.addresses, [base + str(i + 2) for i in range(3)])
                if phase == "storage-seed":
                    self.assertEqual(cluster.servers, [f"{cluster.run_id}-node{i}" for i in range(6)])
                if phase == "storage-ready":
                    self.assertEqual(len(cluster.addresses), 14)
                    self.assertEqual(cluster.addresses[9:12], [base + str(i + 2) for i in range(9, 12)])
            cluster.client = ready
            cluster.diskdb = lambda node: cluster.launch_service(node + 3, ())
            cluster.diskio = lambda node: cluster.launch_service(node + 9, ())
            cluster.chunkdb = lambda node: cluster.launch_service(node + 6, ())
            cluster.chunk_kv = lambda: cluster.launch_service(12, ())
            cluster.access = lambda: cluster.launch_service(13, ())
            with patch("s3_node_fixture.Cluster.start", side_effect=start_metadata),                  patch("s3_node_fixture.start_node", side_effect=launch):
                cluster.start()
            self.assertEqual(cluster.servers, [f"{cluster.run_id}-node{i}" for i in range(14)])
            self.assertEqual([path.parent.name for path in cluster.data_paths], [f"node{i}" for i in range(14)])
            for logical in range(3):
                receipt = json.loads((cluster.artifacts / f"medium-0-{logical + 1}.json").read_text())
                disk = (cluster.data_paths[9 + logical] / "media" / "disk.dat").stat()
                self.assertEqual(receipt["path"], "/opt/crowdb/data/media/disk.dat")
                self.assertEqual(receipt["backing"]["resource_identity"], f"file:{disk.st_dev}:{disk.st_ino}")
                self.assertEqual(receipt["backing"]["capacity_bytes"], disk.st_size)
            mounts = __import__("json").loads((cluster.artifacts / "mounts.json").read_text())
            self.assertEqual(mounts["host_data"], [str(path) for path in cluster.data_paths])

    def test_s3_chunk_kv_restart_selects_fenced_recovery_readiness(self):
        cluster = Mock()
        cluster.timings = {}
        run_recovery(cluster, "chunk-kv")
        cluster.ready_chunk_kv.assert_called_once_with(recovering=True)
        self.assertEqual(cluster.control.call_args_list, [
            call({"action": "kill", "node": 11}),
            call({"action": "start", "node": 11})])

    def test_iceberg_frontends_keep_the_file_grant_lifetime_of_the_server_unless_a_case_names_one(self):
        tomllib = __import__("tomllib")
        self.assertNotIn("file_grant_ttl_ms", tomllib.loads(access_config())["iceberg"])
        named = tomllib.loads(access_config(4000))["iceberg"]
        self.assertEqual((named["file_grant_ttl_ms"], named["large_mirror_copies"]), (4000, 2))
        self.assertEqual(named["small_write"], tomllib.loads(access_config())["iceberg"]["small_write"])
        retired = next(case for case in __import__("scenarios").ICEBERG_CASES if "rust_retired" in case.name)
        self.assertEqual(retired.iceberg_file_grant_ttl_ms, 4000)

    def test_every_test_diskio_chunk_kv_and_chunkdb_name_the_same_write_request_age(self):
        tomllib = __import__("tomllib")
        diskio_config = __import__("diskio_config")
        age = diskio_config.WRITE_REQUEST_AGE_MS
        overrides = Path(__import__("fixture").__file__).resolve().parent / "overrides"
        self.assertEqual(tomllib.loads((overrides / "diskio.toml").read_text())["server"]["max_write_request_age_ms"], age)
        self.assertEqual(tomllib.loads((overrides / "chunk-kv.toml").read_text())["max_write_request_age_ms"], age)
        self.assertEqual(tomllib.loads((overrides / "chunkdb.toml").read_text())["lifecycle"]["max_write_request_age_ms"], age)
        with tempfile.TemporaryDirectory() as root:
            diskio_config.diskio_arguments(Path(root), "0.0.0.0")
            written = tomllib.loads((Path(root) / "diskio.toml").read_text())
        self.assertEqual(written["server"]["max_write_request_age_ms"], age)
        for module in ("chunk_kv_fixture", "s3_node_fixture", "chunkdb_fixture"):
            source = Path(__import__(module).__file__).read_text()
            self.assertIn("max_write_request_age_ms = {WRITE_REQUEST_AGE_MS}", source, module)

    def test_iceberg_gc_cases_on_the_default_idle_interval_take_their_next_window_sooner(self):
        cases = __import__("scenarios").ICEBERG_CASES
        timer_free = [case for case in cases if case.iceberg_gc and case.iceberg_gc_interval_ms is None]
        self.assertEqual(len(timer_free), 4)
        self.assertEqual({case.iceberg_gc_retry_base_ms for case in timer_free}, {200})
        self.assertTrue(all(case.iceberg_gc_retry_base_ms is None for case in cases if case not in timer_free))

    def test_protocol_restart_selects_fenced_recovery_readiness(self):
        for kind in (AccessIcebergCluster, AccessDatasetCluster):
            with self.subTest(kind=kind.__name__):
                cluster = object.__new__(kind)
                cluster.chunk_kv_index = 11
                cluster.ready_chunk_kv = Mock()
                with patch.object(ChunkKvCluster, "control", return_value={"ok": True}):
                    cluster.control({"action": "start", "node": 11})
                cluster.ready_chunk_kv.assert_called_once_with(recovering=True)
