# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Three logical storage nodes with independent production voter containers."""

import ipaddress
import json
import socket

from access_startup import node_config
from allocation import node_data, start_node
from diskio_config import WRITE_REQUEST_AGE_MS, diskio_arguments, file_host_id, prepare_file_disk
from fixture import Cluster, HTTP, wait
from timeout_budget import scaled_timeout


class S3NodeCluster(Cluster):
    def __init__(self, image, artifacts, bundle, **kwargs):
        super().__init__(image, artifacts, node_count=3, stores_per_node=((0,),) * 3,
                         groups=(0, 1, 2, 3), advertise=True, preserve_network=True, **kwargs)
        self.bundle = bundle

    def start(self):
        super().start()
        self.client(self.bundle, "seed", "access_s3::node_failure::seed")
        # Service indexes are logical identities, independent of dependency order.
        base = ipaddress.ip_address(self.addresses[0])
        self.addresses = [str(base + index) for index in range(14)]
        for logical in range(3):
            self.diskdb(logical)
        # Publish bound groups only after every intended owner is live. Otherwise
        # the placement monitor replaces not-yet-started owners during bootstrap.
        for logical in range(3):
            prepare_file_disk(self, 9 + logical, logical + 1, 0, logical + 1, "disk.dat", 5120 << 20)
        self.client(self.bundle, "storage-seed", "access_s3::node_failure::seed")
        for logical in range(3):
            self.diskio(logical)
        self.client(self.bundle, "storage-ready", "access_s3::node_failure::seed")
        for logical in range(3):
            self.chunkdb(logical)
        self.chunk_kv()
        self.access()
        mounted = dict(zip(self.servers, self.data_paths, strict=True))
        self.servers.sort(key=lambda name: int(name.rsplit("node", 1)[1]))
        self.data_paths = [mounted[name] for name in self.servers]
        (self.artifacts / "mounts.json").write_text(json.dumps({
            "container_data": "/opt/crowdb/data",
            "host_data": [str(path) for path in self.data_paths]}, indent=2))
        (self.artifacts / "s3-node-endpoints.json").write_text(json.dumps({
            "endpoint": f"http://{self.addresses[13]}:7500",
            "nodes": [{"rack": n + 1, "node": n + 1, "services": [n, n + 3, n + 6, n + 9]}
                      for n in range(3)]}, indent=2))
        return self

    def launch_service(self, index, arguments, config=None, environment=(), preserve_network=False, data=None):
        address = str(ipaddress.ip_address(self.addresses[0]) + index)
        mounts = ()
        if config:
            path = self.artifacts / f"service-{index}.toml"
            path.write_text(config)
            mounts = (f"type=bind,source={path},target=/opt/crowdb/etc/e2e-service.toml,readonly",)
        observed = start_node(self, index, data or node_data(self, index), arguments, address,
                              mounts=mounts, environment=environment, preserve_network=preserve_network)
        if observed != address:
            raise AssertionError("inspected service endpoint changed")
        self.addresses[index] = observed
        return address

    def diskdb(self, logical):
        index = logical + 3
        address = str(ipaddress.ip_address(self.addresses[0]) + index)
        config = f'''[server]
rpc_workers = 2
http_listen_addr = "0.0.0.0:7101"
rpc_listen_addr = "{address}:7102"
instance_id = "{10001 + logical}"
kv_server_mgmt_seeds = {json.dumps(self.origins)}
[heartbeat]
interval_secs = 2
ttl_secs = 10
ownership_suspect_after_secs = 10
ownership_dead_after_secs = 15
'''
        self.launch_service(index, ("server", "diskdb", "--config", "/opt/crowdb/etc/e2e-service.toml",
                                   "--log-dir", "/opt/crowdb/data/log/diskdb", "--log"), config,
                            preserve_network=True)
        wait(lambda: HTTP.open(f"http://{address}:7101/ready", timeout=5).status, lambda code: code == 200,
             "three-node Diskdb readiness", seconds=scaled_timeout(90))

    def chunkdb(self, logical):
        index = logical + 6
        address = str(ipaddress.ip_address(self.addresses[0]) + index)
        config = f'''[deployment]
mode = "production"
[server]
rpc_workers = 2
http_listen_addr = "0.0.0.0:7301"
rpc_listen_addr = "{address}:7302"
instance_id = "{20000 + logical}"
kv_server_mgmt_seeds = {json.dumps(self.origins)}
keepalive_interval_secs = 1
keepalive_ttl_secs = 10
ownership_suspect_after_secs = 10
ownership_dead_after_secs = 15
[placement]
mode = "protected"
allow_unsafe_ec = false
allow_degraded_failure_domains = false
[lifecycle]
max_write_request_age_ms = {WRITE_REQUEST_AGE_MS}
'''
        self.launch_service(index, ("server", "chunkdb", "--config", "/opt/crowdb/etc/e2e-service.toml",
                                   "--log-dir", "/opt/crowdb/data/log/chunkdb", "--log"), config,
                            preserve_network=True)
        wait(lambda: HTTP.open(f"http://{address}:7301/ready", timeout=5).status, lambda code: code == 200,
             "three-node dynamic Chunkdb readiness", seconds=scaled_timeout(90))

    def diskio(self, logical):
        index = logical + 9
        address = str(ipaddress.ip_address(self.addresses[0]) + index)
        data = node_data(self, index)
        capacity = 5120 * 1024 * 1024
        self.launch_service(index, diskio_arguments(
            data, address, o_direct=False, disks=((f"{logical + 1:x}", "/opt/crowdb/data/media/disk.dat", capacity),),
            log=True, group0={"kv_seeds": list(self.origins), "instance_id": 11001 + logical,
                              "rack_id": logical + 1, "node_id": logical + 1, "disk_group_id": logical + 1,
                              "sync_interval_ms": 200, "registration_ttl_ms": 10000,
                              "auto_discover_disks": True}), preserve_network=True, data=data,
            environment=(f"CROWDB_PHYSICAL_HOST_ID={file_host_id(logical + 1)}",))
        wait(lambda: socket.create_connection((address, 7200), timeout=1).close() or True,
             bool, "three-node DiskIO endpoint", seconds=scaled_timeout(90))

    def chunk_kv(self):
        address = str(ipaddress.ip_address(self.addresses[0]) + 12)
        config = f'''instance_id = 900
rpc_listen_addr = "{address}:7402"
rpc_advertise_addr = "{address}:7402"
http_listen_addr = "0.0.0.0:7401"
http_advertise_addr = "{address}:7401"
group0_mgmt_seeds = {json.dumps(self.origins)}
catalog_refresh_interval_ms = 200
rpc_workers = 1
max_write_request_age_ms = {WRITE_REQUEST_AGE_MS}
[balance]
enabled = false
target_partitions_per_owner = 1
target_partition_bytes = 9223372036854775807
minimum_weighted_improvement_percent = 100
cooldown_ms = 9223372036854775807
max_owner_request_rate = 0
[storage]
metadata_store_id = 0
stream_mirror_copies = 2
tree_chunk_capacity_bytes = 16777216
stream_chunk_capacity_bytes = 16777216
diskio_connections_per_endpoint = 1
diskio_rpc_workers = 1
[bootstrap_partition]
partition_id = {{ high = 1, low = 1 }}
tree_id = 1
stream_name = {{ high = 2, low = 1 }}
owner_epoch = 1
metadata_group_id = 1
'''
        self.launch_service(12, ("server", "chunk-kv", "--config", "/opt/crowdb/etc/e2e-service.toml",
                                "--log-dir", "/opt/crowdb/data/log/chunk-kv", "--log"), config)
        wait(lambda: HTTP.open(f"http://{address}:7401/ready", timeout=5).status, lambda code: code == 200,
             "three-node catalog readiness", seconds=scaled_timeout(90))

    def access(self):
        address = str(ipaddress.ip_address(self.addresses[0]) + 13)
        data = node_data(self, 13)
        config = node_config(self, data, {"s3": {"listen": f"{address}:7500", "tenant": "local", "trusted_network": True,
                                                 "ec_data": 2, "ec_code": 1}, "health": {"listen": "0.0.0.0:7501"}},
                             {"CROWDB_S3_MASTER_KEY": "11" * 32})
        self.launch_service(13, ("server", "access", "s3", "--config", config), data=data)
        wait(lambda: HTTP.open(f"http://{address}:7501/_crowdb/health/ready", timeout=5).status,
             lambda code: code == 200, "three-node S3 readiness", seconds=scaled_timeout(90))
