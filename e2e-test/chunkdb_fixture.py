# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Protected Chunkdb with separately packaged KV and Diskdb dependencies."""

import ipaddress
import json
import socket
import time
from allocation import node_data, start_node
from diskdb_fixture import DiskdbCluster
from diskio_config import WRITE_REQUEST_AGE_MS, diskio_arguments, file_host_id, prepare_file_disk
from fixture import HTTP, wait


class ChunkdbCluster(DiskdbCluster):
    def __init__(self, image, artifacts, bundle, service_instances=(888,), storage_groups=(1,), **kwargs):
        self.service_instances = service_instances
        self.storage_groups = storage_groups
        super().__init__(image, artifacts, bundle,
                         seed_case="chunkdb::hardware::seed", restart_metadata=True, kv_nodes=3, kv_groups=(0, *storage_groups), **kwargs)
        self.disk_group_ids = list(range(1000, 1004))
        self.chunkdb_index = self.diskdb_index + 1

    def start(self):
        super().start()
        endpoints = []
        for offset, instance in enumerate(self.service_instances):
            index = self.chunkdb_index + offset
            endpoints.append(self.start_chunkdb(index, instance))
        (self.artifacts / "chunkdb-endpoints.json").write_text(json.dumps(
            endpoints[0] if len(endpoints) == 1 else {"nodes": endpoints}, indent=2))
        return self

    def start_chunkdb(self, index, instance):
        address = str(ipaddress.ip_address(self.addresses[0]) + index)
        config = self.artifacts / f"chunkdb-{instance}.toml"
        groups = ", ".join(f"{{ store_id = 0, group_id = {group} }}" for group in self.storage_groups)
        config.write_text(f'''[hash_slot_bootstrap]
service_instances = {list(self.service_instances)}
storage_groups = [{groups}]
[server]
rpc_workers = 2
http_listen_addr = "0.0.0.0:7301"
rpc_listen_addr = "{address}:7302"
instance_id = "{instance}"
kv_server_mgmt_seeds = {json.dumps(self.origins)}
keepalive_interval_secs = 1
keepalive_ttl_secs = 10
ownership_suspect_after_secs = 10
ownership_dead_after_secs = 15
''' + self.extra_config())
        observed = start_node(self, index, node_data(self, index),
            ("server", "chunkdb", "--config", "/opt/crowdb/etc/e2e-chunkdb.toml",
             "--log-dir", "/opt/crowdb/data/log/chunkdb", "--log"),
            address=address, mounts=(f"type=bind,source={config},target=/opt/crowdb/etc/e2e-chunkdb.toml,readonly",))
        if observed != address:
            raise AssertionError("Chunkdb inspected IP differs from advertised endpoint")
        self.addresses.append(address)
        self.ready_chunkdb(index)
        return {"ip": address, "rpc_port": 7302, "http_port": 7301, "instance_id": instance}

    def extra_config(self):
        # Retired blocks are reusable after the layout validity plus the write
        # age and one second of clock skew: seven seconds with these values.
        return f'''[lifecycle]
layout_validity_ms = 1000
max_write_request_age_ms = {WRITE_REQUEST_AGE_MS}
'''

    def crash_restart(self):
        started = time.monotonic()
        indices = range(self.chunkdb_index, self.chunkdb_index + len(self.service_instances))
        for index in indices:
            self.command("kill", "--signal", "KILL", self.servers[index])
        super().crash_restart()
        for index in indices:
            self.command("start", self.servers[index])
            self.ready_chunkdb(index)
        self.timings["restart"] = time.monotonic() - started

    def ready_chunkdb(self, index=None):
        index = self.chunkdb_index if index is None else index
        def probe():
            state = json.loads(self.command("inspect", self.servers[index]))[0]["State"]
            if not state["Running"]:
                raise AssertionError("Chunkdb exited: " + self.command("logs", self.servers[index]))
            with HTTP.open(f"http://{self.addresses[index]}:7301/ready", timeout=5) as response:
                return response.status == 200 and response.read() == b"ok"
        wait(probe, bool, "protected Chunkdb readiness")


class ChunkdbStorageCluster(ChunkdbCluster):
    """Six storage failure domains backed by independently owned Diskio nodes."""

    def __init__(self, image, artifacts, bundle, storage_backend="mem", fault_rate=0,
                 diskio_process_exit=False, large_part_disks=False, **kwargs):
        self.options = dict(conversion_enabled=False, conversion_min_seal_age_secs=0,
                            conversion_scan_interval_secs=1, conversion_max_bandwidth_mbps=50,
                            conversion_task_lease_secs=30, repair_enabled=True,
                            repair_scan_interval_secs=1, repair_max_concurrency=4,
                            repair_memory_bytes=67108864, writer_liveness_ms=900000)
        self.storage_backend = storage_backend
        self.fault_rate = fault_rate
        self.diskio_process_exit = diskio_process_exit
        super().__init__(image, artifacts, bundle, **kwargs)
        self.seed_case = ("chunkdb::hardware::seed_persistent_storage" if storage_backend == "file"
                          else "chunkdb::hardware::seed_storage")
        self.disk_bytes = 128 << 20
        if large_part_disks:
            self.disk_bytes *= 16
            self.seed_case = "chunkdb::hardware::seed_multipart_storage"
        self.disk_group_ids = list(range(1000, 1006))

    def diskdb_extra_config(self):
        return "[rebalance]\nenabled = false\nplan_interval_secs = 1\n"

    def extra_config(self):
        o = self.options
        return f'''[lifecycle]
cache_capacity = 10000
sweep_chunk_lock_interval_secs = 60
lock_hold_warn_threshold_ms = 1000
layout_validity_ms = 1000
writer_liveness_ms = {o["writer_liveness_ms"]}
max_write_request_age_ms = {WRITE_REQUEST_AGE_MS}
[conversion]
enabled = {str(o["conversion_enabled"]).lower()}
data_num = 8
code_num = 4
min_seal_age_secs = {o["conversion_min_seal_age_secs"]}
min_mirror_strips = 8
max_concurrency = 4
max_bandwidth_mbps = {o["conversion_max_bandwidth_mbps"]}
scan_interval_secs = {o["conversion_scan_interval_secs"]}
task_lease_secs = {o["conversion_task_lease_secs"]}
[repair]
enabled = {str(o["repair_enabled"]).lower()}
allow_unsafe_placement = false
scan_interval_secs = {o["repair_scan_interval_secs"]}
max_concurrency = {o["repair_max_concurrency"]}
memory_bytes = {o["repair_memory_bytes"]}
'''

    def start(self):
        if self.storage_backend == "file":
            for offset in range(6):
                index = self.chunkdb_index + len(self.service_instances) + offset
                for disk in range(1, 4):
                    disk_id = (1000 + offset) * 10 + disk
                    prepare_file_disk(self, index, 10 + offset, 0, disk_id,
                                      f"disk-{disk_id}.dat", self.disk_bytes)
        super().start()
        base = ipaddress.ip_address(self.addresses[0])
        endpoints = []
        self.client(self.bundle, "storage-unavailable", "chunkdb::io::unavailable_before_services_start")
        self.record_storage_start()
        for offset in range(6):
            index = self.chunkdb_index + len(self.service_instances) + offset
            address = str(base + index)
            rpc_port = self.diskio_port(index) if hasattr(self, "diskio_port") else 7200
            data = node_data(self, index)
            disks = []
            file_backed = self.storage_backend == "file"
            for disk in range(1, 4):
                disk_id = (1000 + offset) * 10 + disk
                path = f"/opt/crowdb/data/media/disk-{disk_id}.dat" if file_backed else ""
                zones = self.disk_bytes if file_backed else [128 << 20] * 4
                disks.append((f"{disk_id:x}", path, zones))
            self.addresses.append(start_node(self, index, data, diskio_arguments(
                data, address, port=rpc_port, o_direct=not file_backed,
                dummy_disk=None if file_backed else self.storage_backend, disks=disks,
                fault_error_rate=self.fault_rate, log=True,
                group0={"kv_seeds": [self.origins[0]], "instance_id": 8000 + offset, "rack_id": 100 + offset,
                        "node_id": 10 + offset, "disk_group_id": 1000 + offset, "sync_interval_ms": 200,
                        "registration_ttl_ms": 10000, "auto_discover_disks": file_backed}), address,
                preserve_network=self.diskio_process_exit,
                environment=(f"CROWDB_PHYSICAL_HOST_ID={file_host_id(10 + offset)}",) if file_backed else ()))
            endpoints.append({"node": index, "ip": address, "rpc_port": rpc_port,
                "instance_id": 8000 + offset, "disk_group_id": 1000 + offset,
                "data": str(data), "backend": self.storage_backend, "fault_rate": self.fault_rate})
        for endpoint in endpoints:
            def reachable(endpoint=endpoint):
                state = json.loads(self.command("inspect", self.servers[endpoint["node"]]))[0]["State"]
                if not state["Running"]:
                    raise AssertionError("Diskio exited: " + self.command("logs", self.servers[endpoint["node"]]))
                with socket.create_connection((endpoint["ip"], endpoint["rpc_port"]), timeout=1):
                    return True
            wait(reachable, bool, "packaged storage Diskio RPC listener")
        (self.artifacts / "storage-endpoints.json").write_text(json.dumps(endpoints, indent=2))
        self.client(self.bundle, "storage-ready", "chunkdb::io::ready")
        return self

    def record_storage_start(self):
        (self.artifacts / "storage-started-at-ms").write_text(str(time.time_ns() // 1_000_000))

    def crash_restart(self):
        started = time.monotonic()
        first = self.chunkdb_index + len(self.service_instances)
        diskio_indices = range(first, first + 6)
        for index in diskio_indices:
            self.command("kill", "--signal", "KILL", self.servers[index])
        super().crash_restart()
        self.record_storage_start()
        for index in diskio_indices:
            self.command("start", self.servers[index])
        self.client(self.bundle, "storage-ready-recovered", "chunkdb::io::ready")
        self.timings["restart"] = time.monotonic() - started

    def control(self, body):
        if body.get("action") != "configure-chunkdb":
            return super().control(body)
        if body.get("node") != self.chunkdb_index:
            raise ValueError("only the owned Chunkdb configuration may change")
        options = body.get("options")
        if not isinstance(options, dict) or set(options) != set(self.options):
            raise ValueError("configuration must contain the complete supported options")
        for key, value in options.items():
            expected = bool if key.endswith("enabled") else int
            minimum = 0 if key == "conversion_min_seal_age_secs" else 1
            if type(value) is not expected or (expected is int and not minimum <= value <= 268435456):
                raise ValueError("invalid Chunkdb runtime configuration value")
        super().control({"action": "status", "node": self.chunkdb_index})
        super().control({"action": "kill", "node": self.chunkdb_index})
        self.options = options
        path = self.artifacts / "chunkdb-888.toml"
        prefix = path.read_text().split("[lifecycle]", 1)[0]
        path.write_text(prefix + self.extra_config())
        state = super().control({"action": "start", "node": self.chunkdb_index})
        self.ready_chunkdb()
        return state
