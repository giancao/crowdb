# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Failure ownership and resource contracts without a container daemon."""

import contextlib
import io
import json
import tempfile
import subprocess
import tomllib
import unittest
from pathlib import Path
from unittest.mock import patch

from fixture import LABEL, Cluster, redact, docker
from kv_node import arguments as kv_arguments
from run import capacity
from allocation import OVERRIDES, OVERRIDES_TARGET, merged, start_node, toml_text


class Daemon:
    def __init__(self):
        self.resources = {("container", "unrelated"): "other-run"}
        self.fail_cleanup = False

    def __call__(self, *args, **_kwargs):
        if args[:2] == ("network", "create") or args[:2] == ("volume", "create"):
            self.resources[(args[0], args[-1])] = args[args.index("--label") + 1].split("=", 1)[1]
            return args[-1]
        if args[0] == "run":
            name = args[args.index("--name") + 1]
            self.resources[("container", name)] = args[args.index("--label") + 1].split("=", 1)[1]
            raise RuntimeError("first server failed after allocation")
        if args[1] == "ls":
            owner = next(value.split("=", 2)[2] for value in args if value.startswith("label="))
            return "\n".join(name for (kind, name), label in self.resources.items() if kind == args[0] and label == owner)
        if args[1] == "rm":
            if self.fail_cleanup:
                raise RuntimeError("daemon cleanup unavailable")
            del self.resources[(args[0], args[-1])]
        return ""


class FixtureTest(unittest.TestCase):
    def test_deferred_node_records_owned_static_address_without_starting(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = Cluster("image", directory)
            calls = []
            address = "10.20.30.4"
            info = [{"NetworkSettings": {"Networks": {cluster.run_id: {
                "IPAddress": "", "IPAMConfig": {"IPv4Address": address}}}}}]
            def command(*args):
                calls.append(args)
                return json.dumps(info) if args[0] == "inspect" else "created"
            cluster.command = command
            self.assertEqual(start_node(cluster, 2, Path(directory), ("server", "diskio"),
                                        address, running=False, pids_limit=512), address)
            self.assertEqual(calls[0][0], "create")
            self.assertEqual(calls[0][calls[0].index("--pids-limit") + 1], "512")
            self.assertEqual(cluster.servers, cluster.containers)
            self.assertIn(f"{LABEL}={cluster.run_id}", calls[0])
            info[0]["NetworkSettings"]["Networks"][cluster.run_id]["IPAMConfig"]["IPv4Address"] = "other"
            with self.assertRaisesRegex(AssertionError, "explicit network address"):
                start_node(cluster, 3, Path(directory), (), address, running=False)
            with self.assertRaisesRegex(ValueError, "explicit advertised address"):
                start_node(cluster, 4, Path(directory), (), running=False)

    def test_cluster_nodes_allow_io_uring(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = Cluster("image", directory)
            calls = []
            info = [{"NetworkSettings": {"Networks": {cluster.run_id: {"IPAddress": "10.20.30.4"}}}}]

            def command(*args):
                calls.append(args)
                return json.dumps(info) if args[0] == "inspect" else "created"

            cluster.command = command
            start_node(cluster, 0, Path(directory), (), "10.20.30.4")
            self.assertIn(("--security-opt", "seccomp=unconfined"),
                          tuple(zip(calls[0], calls[0][1:])))

    def test_a_case_adds_its_service_overrides_to_those_every_node_container_carries(self):
        with tempfile.TemporaryDirectory() as directory:
            info = lambda cluster: json.dumps(
                [{"NetworkSettings": {"Networks": {cluster.run_id: {"IPAddress": "10.20.30.4"}}}}])

            def mounted(cluster):
                calls = []
                cluster.command = lambda *args: calls.append(args) or (info(cluster) if args[0] == "inspect" else "created")
                start_node(cluster, 0, Path(directory), (), "10.20.30.4")
                return next(value for flag, value in zip(calls[0], calls[0][1:])
                            if flag == "--mount" and value.endswith(f"target={OVERRIDES_TARGET},readonly"))

            self.assertEqual(mounted(Cluster("image", directory)),
                             f"type=bind,source={OVERRIDES},target={OVERRIDES_TARGET},readonly")
            text = "[storage]\nstream_chunk_capacity_bytes = 1048576\n[balance]\ntarget_partitions_per_owner = 4\n"
            cluster = Cluster("image", directory, service_overrides=(("chunk-kv", text),))
            source = cluster.artifacts / "overrides"
            self.assertEqual(mounted(cluster), f"type=bind,source={source},target={OVERRIDES_TARGET},readonly")
            # The case's keys are laid over the file of its kind: it keeps the test timing it does not name.
            shared = tomllib.loads((OVERRIDES / "chunk-kv.toml").read_text())
            carried = tomllib.loads((source / "chunk-kv.toml").read_text())
            self.assertEqual(carried["storage"],
                             {**shared.get("storage", {}), "stream_chunk_capacity_bytes": 1048576})
            self.assertEqual(carried["balance"], {**shared["balance"], "target_partitions_per_owner": 4})
            self.assertEqual({key: value for key, value in carried.items() if key not in ("storage", "balance")},
                             {key: value for key, value in shared.items() if key not in ("storage", "balance")})
            # The other kinds are carried as they are.
            others = lambda directory: {path.name: path.read_text() for path in directory.iterdir()
                                        if path.name != "chunk-kv.toml"}
            self.assertEqual(others(source), others(OVERRIDES))
            # A case about the defaults of the product carries no file for that kind.
            plain = Cluster("image", directory, service_overrides=(("chunk-kv", None),))
            mounted(plain)
            self.assertFalse((plain.artifacts / "overrides" / "chunk-kv.toml").exists())
            self.assertEqual(others(plain.artifacts / "overrides"), others(OVERRIDES))

    def test_an_override_table_is_written_back_as_the_toml_it_was_read_from(self):
        table = {"catalog_refresh_interval_ms": 1000, "name": "a \"quoted\" value", "enabled": True,
                 "ports": [1, 2], "storage": {"stream_chunk_capacity_bytes": 1048576},
                 "outer": {"inner": {"key": 1.5}}}
        self.assertEqual(tomllib.loads(toml_text(table)), table)
        self.assertEqual(merged({"a": {"b": 1, "c": 2}, "d": 3}, {"a": {"c": 4}, "e": {"f": 5}}),
                         {"a": {"b": 1, "c": 4}, "d": 3, "e": {"f": 5}})
        with self.assertRaisesRegex(ValueError, "nested array"):
            toml_text({"servers": [{"host": "a"}]})

    def test_a_direct_kv_node_takes_its_tunables_from_the_configuration_of_its_case(self):
        with tempfile.TemporaryDirectory() as directory:
            text = "[server]\nkeepalive_interval_secs = 1\n"
            cluster = Cluster("image", directory, wire_replicas=False, kv_config=text)
            started = []

            def start(*args, **options):
                started.append((args, options))
                return "10.20.30.4"

            with patch("fixture.create_network", return_value=None), patch("fixture.start_node", start), \
                    patch.object(Cluster, "ready"):
                cluster.start()
            data, arguments, options = started[0][0][2], started[0][0][3], started[0][1]
            written = (data / "kv.toml").read_text()
            self.assertTrue(written.startswith('election_profile = "e2e"\n' + text))
            node = written[written.index("[node]"):]
            for line in ('root = "/opt/crowdb/data/kv"', "management_port = 7000", "replica = 1",
                         'kv_backend = "block"', 'wal_backend = "block-device"', "stores = [0]", "groups = [1]"):
                self.assertIn(line, node)
            self.assertEqual(arguments, ("server", "paxos-kv", "--config", "/opt/crowdb/data/kv.toml",
                                         "--log-dir", "/opt/crowdb/data/log/kv", "--log"))
            self.assertNotIn("mounts", options)

    def test_wired_nodes_get_their_groups_from_the_fixture_before_they_are_wired(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = Cluster("image", directory, node_count=2, store_ids=(0, 0), groups=(0, 1))
            calls, written = [], []

            def start(_cluster, _index, data, *_args, **_options):
                written.append((data / "kv.toml").read_text())
                return "10.20.30.4"

            with patch("fixture.create_network", return_value=None), patch("fixture.start_node", start), \
                    patch("fixture.ready_nodes", lambda _origins, _stores, groups, *_: calls.append(("ready", groups))), \
                    patch("fixture.create_groups", lambda _origins, _stores, groups, _: calls.append(("create", groups))), \
                    patch("fixture.wire_nodes", lambda *args: calls.append(("wire", args[3]))):
                cluster.start()
                cluster.ready()
            self.assertTrue(all("groups = []" in text.split("[node]")[1] for text in written))
            self.assertEqual(calls, [("ready", ((), ())), ("create", (0, 1)), ("wire", (0, 1)),
                                     ("ready", ((0, 1), (0, 1)))])

    def test_kv_node_keys_are_written_into_the_node_table(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = Cluster("image", directory, node_count=1, store_ids=(0,),
                              node_keys=({"node_id": 2, "instance_id": 9001},))
            data = Path(directory) / "data"
            data.mkdir()
            kv_arguments(cluster, 0, "10.20.30.4", data)
            node = (data / "kv.toml").read_text().split("[node]")[1]
            for line in ("node_id = 2", "instance_id = 9001", 'management_addr = "10.20.30.4"',
                         'management_advertise_addr = "10.20.30.4"'):
                self.assertIn(line, node)

    def test_invalid_pid_budget_fails_before_allocating_a_node(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = Cluster("image", directory)
            with patch.object(cluster, "command") as command:
                for limit in (0, -1, 4097, True, "512"):
                    with self.assertRaisesRegex(ValueError, "PID limit"):
                        start_node(cluster, 0, None, (), pids_limit=limit)
                command.assert_not_called()
                self.assertEqual(cluster.containers, [])

    def test_logs_keep_stderr_and_inspection_keeps_machine_readable_stdout(self):
        completed = subprocess.CompletedProcess([], 0, '{"status":"ok"}', "fatal server error")
        with patch("fixture.subprocess.run", return_value=completed):
            self.assertIn("fatal server error", docker("logs", "owned-node"))
            self.assertEqual(json.loads(docker("inspect", "owned-node")), {"status": "ok"})

    def test_partial_start_removes_allocated_resources_only(self):
        with tempfile.TemporaryDirectory() as directory:
            daemon = Daemon()
            cluster = Cluster("image", directory, daemon)
            with self.assertRaisesRegex(RuntimeError, "first server failed"), cluster:
                self.fail("failed startup must never enter test body")
            self.assertEqual(daemon.resources, {("container", "unrelated"): "other-run"})
            self.assertTrue(cluster.closed)
            self.assertTrue(list(Path(directory).rglob("*logs.log")))

    def test_cleanup_failure_preserves_the_original_error(self):
        with tempfile.TemporaryDirectory() as directory:
            daemon = Daemon()
            daemon.fail_cleanup = True
            cluster = Cluster("image", directory, daemon)
            cluster.case_name = "owned-startup"
            output = io.StringIO()
            with contextlib.redirect_stdout(output), \
                    self.assertRaisesRegex(RuntimeError, "first server failed") as caught, cluster:
                pass
            self.assertIn("owned cleanup failed", " ".join(caught.exception.__notes__))
            self.assertEqual(output.getvalue().count("[FAILED CASE] owned-startup:"), 1)
            self.assertIn("[CLEANUP ERROR] owned-startup: owned cleanup failed", output.getvalue())
            self.assertIn("daemon cleanup unavailable", output.getvalue())

    def test_cleanup_failure_after_client_success_prints_the_actual_case_and_error(self):
        with tempfile.TemporaryDirectory() as directory:
            daemon = Daemon()
            daemon.fail_cleanup = True
            cluster = Cluster("image", directory, daemon)
            cluster.case_name = "owned-successful-client"
            cluster.network_created = True
            daemon.resources[("network", cluster.run_id)] = cluster.run_id
            output = io.StringIO()
            with patch.object(cluster, "start", return_value=cluster), \
                    contextlib.redirect_stdout(output), \
                    self.assertRaisesRegex(RuntimeError, "owned cleanup failed"), cluster:
                pass
            self.assertIn("[FAILED CASE] owned-successful-client: owned cleanup failed", output.getvalue())
            self.assertIn("daemon cleanup unavailable", output.getvalue())
            self.assertIn(str(cluster.artifacts), output.getvalue())
            self.assertEqual(cluster.timings["status"], "failed")
            self.assertEqual(json.loads((cluster.artifacts / "timing.json").read_text())["status"], "failed")

    def test_interruption_tears_down_and_keeps_other_fixture(self):
        with tempfile.TemporaryDirectory() as directory:
            daemon = Daemon()
            cluster = Cluster("image", directory, daemon)
            cluster.network_created = True
            daemon.resources[("network", cluster.run_id)] = cluster.run_id
            with patch.object(cluster, "start", return_value=cluster), self.assertRaises(KeyboardInterrupt), cluster:
                raise KeyboardInterrupt
            self.assertEqual(daemon.resources, {("container", "unrelated"): "other-run"})

    def test_close_does_not_remove_a_name_owned_by_another_run(self):
        with tempfile.TemporaryDirectory() as directory:
            daemon = Daemon()
            cluster = Cluster("image", directory, daemon)
            cluster.containers.append("unrelated")
            cluster.close()
            self.assertIn(("container", "unrelated"), daemon.resources)

    def test_collection_failure_still_cleans_and_cannot_pass(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = Cluster("image", directory, Daemon())
            with patch.object(cluster, "start", return_value=cluster), \
                 patch.object(cluster, "diagnostics", side_effect=OSError("artifact disk full")), \
                 self.assertRaisesRegex(OSError, "artifact disk full"), cluster:
                pass
            self.assertTrue(cluster.closed)

    def test_capacity_shares_cpu_but_keeps_memory_bounded(self):
        self.assertEqual(capacity(8, 4, 8192), 2)
        self.assertEqual(capacity(8, 16, 2048), 1)
        self.assertEqual(capacity(2, 4, 8192, nodes=14, node_cpus=1), 1)
        self.assertEqual(capacity(2, 4, 16384, nodes=14, node_cpus=1), 2)
        for args in ((0, 4, 4096), (1, 1, 4096), (2, 4, 1024)):
            with self.assertRaises(ValueError):
                capacity(*args)
        with self.assertRaises(ValueError):
            capacity(1, 4, 8192, node_cpus=0)

    def test_restart_retains_direct_host_and_peer_endpoints(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = Cluster("image", directory)
            cluster.servers, cluster.addresses = ["server"], ["172.18.0.2"]
            cluster.origins = ["http://172.18.0.2:7000"]
            info = {"NetworkSettings": {"Networks": {cluster.run_id: {"IPAddress": "172.18.0.2"}}}}
            cluster.command = lambda *_args: json.dumps([info])
            cluster.refresh_endpoints()
            self.assertEqual(cluster.origins, ["http://172.18.0.2:7000"])
            info["NetworkSettings"]["Networks"][cluster.run_id]["IPAddress"] = "172.18.0.3"
            with self.assertRaisesRegex(AssertionError, "peer RPC address changed"):
                cluster.refresh_endpoints()

    def test_faults_target_servers_and_never_completed_clients(self):
        with tempfile.TemporaryDirectory() as directory:
            calls = []
            cluster = Cluster("image", directory, lambda *args: calls.append(args))
            cluster.servers = ["server"]
            cluster.containers = ["server", "finished-client"]
            with patch.object(cluster, "refresh_endpoints"), patch.object(cluster, "ready"):
                cluster.crash_restart()
            self.assertEqual(calls, [("kill", "--signal", "KILL", "server"), ("start", "server")])

    def test_diagnostics_redact_credentials(self):
        result = redact({"Env": ["PASSWORD=hidden", "CROWDB_E2E_TOKEN=private"], "secret": "other"})
        for value in ("hidden", "private", "other"):
            self.assertNotIn(value, result)
        self.assertIn("<redacted>", result)
        self.assertEqual(LABEL, "org.crowdb.e2e.run")
