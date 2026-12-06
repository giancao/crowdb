# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Fixed-port standalone KV release-node launch configuration.

A KV server reads its whole configuration from one file, so a fixture writes that
file into the node's data directory. Where its log goes is a launch argument.
"""

import json

DATA = "/opt/crowdb/data"
CONFIG = f"{DATA}/kv.toml"


def arguments(cluster, index, address, data):
    """Write `kv.toml` into the node's data directory and return the launch arguments.

    The file holds the cluster's shared tunables and this node's `[node]` table:
    listeners, root, backends, the stores and groups created on the first start,
    and the keys of `cluster.node_keys[index]`. A cluster that wires its nodes
    names no group here: the fixture creates them before it wires them.
    """
    groups = [] if cluster.deferred_groups else list(cluster.groups_per_node[index])
    node = {"root": f"{DATA}/kv", "management_port": 7000, "rpc_ports": list(range(7001, 7012)),
            "replica": index + 1, "kv_backend": "block", "wal_backend": "block-device",
            "stores": list(cluster.stores_per_node[index]), "groups": groups}
    if address:
        node["management_addr"] = node["management_advertise_addr"] = address
    node.update(cluster.node_keys[index])
    lines = ['election_profile = "e2e"', cluster.kv_config or "", "[node]"]
    lines.extend(f"{key} = {json.dumps(value)}" for key, value in node.items())
    (data / "kv.toml").write_text("\n".join(lines) + "\n")
    return ("server", "paxos-kv", "--config", CONFIG, "--log-dir", f"{DATA}/log/kv", "--log")
