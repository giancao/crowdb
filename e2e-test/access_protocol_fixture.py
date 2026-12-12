# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Normal combined S3/Iceberg listeners with independent protection policies."""

import ipaddress
import json

from access_startup import node_config, iceberg_credentials
from allocation import node_data, start_node
from chunk_kv_fixture import ChunkKvCluster
from fixture import HTTP, wait


class AccessProtocolCluster(ChunkKvCluster):
    def start(self):
        super().start()
        self.client(self.bundle, "iceberg-initialize", "access_iceberg::initialize")
        index = len(self.servers)
        address = str(ipaddress.ip_address(self.addresses[0]) + index)
        data = node_data(self, index)
        policy = {"conversion_enabled": False, "mirror_copies": 2}
        config = node_config(self, data, {
            "s3": {"listen": f"{address}:7500", "tenant": "local", "region": "us-east-1", "trusted_network": True,
                   "ec_data": 2, "ec_code": 1, "large_prefetch_strips_per_chunk": 2,
                   "large_memory_budget_bytes": 67108864, "small_write": policy},
            "iceberg": {"listen": f"{address}:7502", "ec_data": 4, "ec_code": 2, "large_prefetch_strips_per_chunk": 3,
                        "large_memory_budget_bytes": 100663296, "small_write": policy, "gc": {"enabled": False}},
            "health": {"listen": "0.0.0.0:7501"},
        }, {"CROWDB_S3_MASTER_KEY": "11" * 32, **iceberg_credentials()})
        observed = start_node(self, index, data, ("server", "access", "--config", config), address)
        if observed != address:
            raise AssertionError("combined Access inspected IP differs from its listener address")
        self.addresses.append(observed)
        def probe():
            state = json.loads(self.command("inspect", self.servers[index]))[0]["State"]
            if not state["Running"]:
                raise AssertionError("combined Access exited: " + self.command("logs", self.servers[index]))
            with HTTP.open(f"http://{address}:7501/_crowdb/health/ready", timeout=5) as response:
                if response.status != 200:
                    return False
            import urllib.request
            request = urllib.request.Request(f"http://{address}:7502/v1/config",
                                             headers={"Authorization": "Bearer " + "r" * 32})
            with HTTP.open(request, timeout=5) as response:
                return response.status == 200
        wait(probe, bool, "combined Access S3 and Iceberg readiness")
        return self
