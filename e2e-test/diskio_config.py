# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""DiskIO reads its whole configuration from one file, so a fixture writes that file.

Where its log goes is a launch argument, as for every other service.
"""

import json

DATA = "/opt/crowdb/data"

# The oldest write a test DiskIO admits, and how long a test Chunk-KV waits for the
# writes of a killed owner to age out: five seconds where production has thirty.
# The two must agree; a waiter with the smaller value would take over too early.
# A test ChunkDB names the same age for its finalizer and for block reuse, where
# production names five minutes.
WRITE_REQUEST_AGE_MS = 5000


def file_host_id(node):
    return f"fixture-node-{node}"


def prepare_file_disk(cluster, index, node, high, low, name, capacity):
    """Create an owned sparse medium before the seed client publishes its identity."""
    data = cluster.data_root / f"node{index}" / "media"
    data.mkdir(parents=True, exist_ok=True)
    path = data / name
    with path.open("xb") as medium:
        medium.truncate(capacity)
    path.chmod(0o666)
    stat = path.stat()
    record = {"path": f"{DATA}/media/{name}", "backing": {
        "physical_host_id": file_host_id(node),
        "resource_identity": f"file:{stat.st_dev}:{stat.st_ino}",
        "capacity_bytes": stat.st_size}}
    (cluster.artifacts / f"medium-{high}-{low}.json").write_text(json.dumps(record))


def diskio_arguments(data, bind, port=7200, o_direct=True, dummy_disk=None, disks=(),
                     fault_error_rate=None, fault_latency=None, group0=None, log=False):
    """Write `diskio.toml` into the node's data directory and return the launch arguments.

    `disks` holds `(hex id, path in the container, zone capacity or list of zone capacities)`; `fault_latency` is
    `(min ms, max ms)`; `group0` holds the keys of `[group0]`, with `node_id` moved to `[server]`.
    """
    group0 = dict(group0 or {})
    server = {"bind_address": bind, "listen_port": port, "o_direct": o_direct,
              "max_write_request_age_ms": WRITE_REQUEST_AGE_MS}
    if "node_id" in group0:
        server["node_id"] = group0.pop("node_id")
    if dummy_disk is not None:
        server["dummy_disk_type"] = dummy_disk
    if fault_error_rate is not None:
        server["fault_error_rate"] = float(fault_error_rate)
    if fault_latency is not None:
        server["fault_latency_min_ms"], server["fault_latency_max_ms"] = fault_latency
    sections = [("server", server)]
    if group0:
        sections.append(("group0", group0))
    lines = []
    for name, values in sections:
        lines.append(f"[{name}]")
        lines.extend(f"{key} = {json.dumps(value)}" for key, value in values.items())
        lines.append("")
    for identity, path, capacity in disks:
        key = "zone_capacities" if isinstance(capacity, list) else "zone_capacity"
        lines += ["[[disk]]", f"id = {json.dumps(identity)}", f"path = {json.dumps(path)}",
                  f"{key} = {json.dumps(capacity)}", ""]
    (data / "diskio.toml").write_text("\n".join(lines))
    logs = ("--log-dir", f"{DATA}/log/diskio") if log else ()
    return ("server", "diskio", "--config", f"{DATA}/diskio.toml", *logs)
