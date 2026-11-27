# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Sustained physical outage with current Access recovery and retained S3 reads."""

import json
import subprocess
import time

from fixture import request, wait
from console_cli_io_fault import DiskIoOutage
from console_cli_readiness import observe_unavailable

TERMINAL_OUTCOME = "writer outcome requires durable replay; stopping for supervisor restart"


def health_snapshot(cluster, label):
    observed = []
    for index, name in enumerate(cluster.servers):
        identity = cluster.inspect_owned(name)["Id"]
        port = cluster.access_listeners(index)["health_port"]
        url = f"http://{cluster.addresses[index]}:{port}/_crowdb/health/ready"
        try:
            value = cluster.command("exec", identity, "curl", "--silent", "--show-error",
                                    "--max-time", "3", url)
            observed.append(json.loads(value))
        except (RuntimeError, ValueError) as error:
            observed.append({"error": str(error)})
    (cluster.artifacts / f"access-health-{label}.json").write_text(json.dumps(observed, indent=2))
    return observed


def chunk_kv_logs(cluster, identities, nodes):
    return [cluster.command("exec", identity, "sh", "-c",
                            f"cat /opt/crowdb/data/log/chunk-kv-{node}/crowdb-chunk-kv-server-[0-9]*.log")
            for identity, node in zip(identities, nodes)]


def block_and_write(cluster, outage, exercised):
    with (cluster.artifacts / "fault-s3.log").open("w") as output:
        clients = []
        try:
            with outage:
                outage.verify()
                print("Blocked three owned DiskIO listeners until a writer's outcome is terminal", flush=True)
                for number in range(3):
                    clients.append(subprocess.Popen(cluster.arguments("s3", "object", "put",
                        "writer-recovery", f"during-{number}", "--text", "during-fault"),
                        env=cluster.environment(), stdout=output, stderr=output))
                # Payload writes can fail before reaching the metadata journal.
                clients.append(subprocess.Popen(cluster.arguments("s3", "bucket", "put",
                    "writer-recovery-metadata-fault"), env=cluster.environment(),
                    stdout=output, stderr=output))
                observe_unavailable(cluster.artifacts,
                                    lambda: health_snapshot(cluster, "paused"),
                                    len(cluster.servers), exercised)
                outage.verify()
        finally:
            for client in clients:
                try:
                    client.wait(timeout=60)
                except subprocess.TimeoutExpired:
                    client.kill()
                    client.wait()


def managed_processes(cluster):
    processes = {}
    for index, name in enumerate(cluster.servers):
        identity = cluster.inspect_owned(name)["Id"]
        node = cluster.read_owned("node-binding.json", index)["node_id"]
        status = json.loads(cluster.command("exec", identity, "cat",
                                          "/opt/crowdb/run/status/monitor.json"))
        for kind in ("chunk-kv", "access"):
            service = f"{kind}-{node}"
            current = status["services"][service]
            assert type(current.get("pid")) is int and current["pid"] > 1, current
            processes[service] = {key: current[key] for key in ("pid", "generation")}
    return processes


def placement_settled(catalog):
    entries = catalog["entries"]
    if not entries or catalog["next"] is not None:
        return False
    if not all(entry["state"] == "Serving" and entry["transition_id"] is None
               and entry["artifact"].get("tail_overlay") is None for entry in entries):
        return False
    balance = catalog["balance"]
    if balance.get("generation") != catalog["generation"]:
        return False
    return balance["reason"] == "within tolerance" or (
        balance["reason"] == "no useful safe move" and all(
            (entry["balance"] or {}).get("partition", {}).get("reason")
            in ("no improving target", "insufficient benefit") for entry in entries))


def placement_complete(catalog):
    """The count balance is done: every owner has its share and nothing moves.

    The balance report covers moves only. A split toward the policy's
    partition count is planned separately and shows in the catalog only when
    it publishes, so a settled catalog below that count can sit just before a
    split. At the count the policy asks for, no further split is planned.
    """
    if not placement_settled(catalog):
        return False  # Also the case while no balance report describes this catalog.
    balance = catalog["balance"]
    target = len(balance["owners"]) * int(balance["policy"]["target_partitions_per_owner"])
    return len(catalog["entries"]) >= target


def terminal_writer_recovery(cluster, cluster_id):
    origin = f"http://{cluster.addresses[0]}:6135"
    inputs = cluster.state()
    identities = [cluster.inspect_owned(name)["Id"] for name in cluster.servers]
    cluster.invoke("s3", "bucket", "put", "writer-recovery")
    cluster.invoke("s3", "object", "put", "writer-recovery", "before",
                   "--text", "acknowledged-before-fault")
    catalog = wait(lambda: request(origin, "/api/chunk-kv/catalog"), placement_complete,
                   "terminal writer fault requires the complete ChunkKV count balance", seconds=180)
    (cluster.artifacts / "placement-before-fault.json").write_text(json.dumps(catalog, indent=2))
    before = request(origin, "/api/servers")
    processes_before = managed_processes(cluster)
    services = [service for service in before if service.get("service_type") == "diskio"]
    assert len(services) == 3, services
    pauses = []
    for service in services:
        index = next(index for index in range(3)
                     if cluster.read_owned("node-binding.json", index)["node_id"] == service["node_id"])
        pid = service["pid"]
        assert type(pid) is int and pid > 1, service
        pauses.append((identities[index], pid))
    (cluster.artifacts / "fault-injection.json").write_text(json.dumps({
        "diskio_processes": pauses, "fault": "owned-namespace DiskIO packet drop",
        "held_until": TERMINAL_OUTCOME}, indent=2))
    nodes = [cluster.read_owned("node-binding.json", index)["node_id"] for index in range(3)]
    # The outage lasts until a write caught in it ends without a known outcome.
    block_and_write(cluster, DiskIoOutage(cluster), lambda: any(
        TERMINAL_OUTCOME in log for log in chunk_kv_logs(cluster, identities, nodes)))
    # No application traffic until independent health observation reports recovery.
    started = time.monotonic()
    try:
        report = json.loads(cluster.invoke("cluster", "check", "--wait", "180", "--json"))
    finally:
        health = health_snapshot(cluster, "checked")
    assert report["phase"] == "ready" and report["observation"]["cluster_id"] == cluster_id, report
    recovery_seconds = time.monotonic() - started
    assert all(value.get("ready") is True for value in health), health
    assert all(value.get("observation", {}).get("state") == "current" for value in health), health
    assert inputs == cluster.state(), "fault recovery changed accepted launch inputs"
    assert identities == [cluster.inspect_owned(name)["Id"] for name in cluster.servers]
    processes_after = managed_processes(cluster)
    (cluster.artifacts / "process-recovery.json").write_text(json.dumps({
        "before": processes_before, "after": processes_after}, indent=2))
    old = {key: value["pid"] for key, value in processes_before.items() if key.startswith("chunk-kv-")}
    new = {key: value["pid"] for key, value in processes_after.items() if key.startswith("chunk-kv-")}
    restarted = [service for service in old if old[service] != new.get(service)]
    assert restarted, (old, new)
    access = lambda rows: {key: value for key, value in rows.items() if key.startswith("access-")}
    assert len(access(processes_before)) == 3 and access(processes_before) == access(processes_after), (
        "healthy Access processes restarted", processes_before, processes_after)
    recovery_logs = chunk_kv_logs(cluster, identities, nodes)
    for node, log in zip(nodes, recovery_logs):
        (cluster.artifacts / f"chunk-session-{node}.log").write_text(log)
    assert any(TERMINAL_OUTCOME in log for log in recovery_logs), "fault did not exercise terminal writer replay"
    cluster.invoke("s3", "object", "put", "writer-recovery", "after",
                   "--text", "acknowledged-after-fault")
    for address in cluster.addresses:
        for key in ("before", "after"):
            value = cluster.invoke("s3", "object", "get", "writer-recovery", key,
                                   endpoint=f"http://{address}:6135")
            assert value == f"acknowledged-{key}-fault", value
    (cluster.artifacts / "recovery-proof.json").write_text(json.dumps({
        "cluster_id": cluster_id, "old_pids": old, "new_pids": new, "restarted": restarted,
        "access_processes": access(processes_after), "recovery_seconds": recovery_seconds,
        "retained_reads": 3, "new_reads": 3}, indent=2))
    cluster.current_readiness(cluster_id)
    print("PASS automatic durable replay, cached Access recovery and operator stop fencing", restarted, flush=True)
