# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Retained CLI metadata and data semantics against normal admitted nodes."""

import json
import signal
import subprocess
import time

from fixture import request, wait


def observation(cluster):
    obsolete = cluster.root / "obsolete-console.toml"
    obsolete.write_text("invalid legacy configuration")
    cluster.extra_environment = {"CROWDB_CLI_STATE": str(obsolete)}
    for index in range(3):
        endpoint = cluster.endpoint(index)
        status = json.loads(cluster.invoke("cluster", "status", "--json", endpoint=endpoint))
        assert status["phase"] == "ready" and status["observation"]["cluster_id"] == cluster.cluster_id
        for domain in ("rack", "node"):
            assert "1" in cluster.invoke("cluster", domain, "list", endpoint=endpoint)
        assert "store 0" in cluster.invoke("cluster", "topology", "--node", "1", endpoint=endpoint)
    assert obsolete.read_text() == "invalid legacy configuration"


def hardware(cluster):
    cluster.invoke("cluster", "rack", "add", "--id", "71", "--name", "cli-rack")
    assert "cli-rack" in cluster.invoke("cluster", "rack", "list", endpoint=cluster.endpoint(1))
    cluster.invoke("cluster", "node", "add", "--id", "701", "--rack", "71",
                   "--host", "192.0.2.71", "--ssh-credential-ref", "fixture-reference")
    assert "192.0.2.71" in cluster.invoke("cluster", "node", "list", endpoint=cluster.endpoint(2))
    cluster.invoke("cluster", "node", "remove", "--id", "701", endpoint=cluster.endpoint(1))
    assert "192.0.2.71" not in cluster.invoke("cluster", "node", "list")
    cluster.invoke("cluster", "rack", "remove", "--id", "71")
    assert "cli-rack" not in cluster.invoke("cluster", "rack", "list")


def disk_status(cluster, disk):
    """The lines `cluster disk status --disk` prints: the state, its revision, what removal waits for."""
    lines = cluster.invoke("cluster", "disk", "status", "--disk", disk).splitlines()
    head = lines[0].split(": ", 1)[1].split()
    revision = head[2] if len(head) == 3 and head[1] == "revision" else None
    return head[0], revision, lines[1:]


def disks(cluster):
    """A disk is added, taken Offline, removed, added again and brought Online by the CLI alone."""
    listed = lambda: {tuple(line.split("\t")) for line in cluster.invoke("cluster", "disk", "list").splitlines()}
    rack, node, group = next(line.split("\t")[:3]
                             for line in cluster.invoke("cluster", "disk-group", "list").splitlines())
    secret = cluster.root / "ssh-password"
    secret.write_text("crowdb\n")
    secret.chmod(0o600)
    # Host keys of this run only: addresses are used again by later runs.
    cluster.extra_environment = {"CROWDB_PAXOS_KV_KNOWN_HOSTS": str(cluster.root / "known_hosts")}
    ssh = ("--password-file", str(secret))
    target = ("--node", node, "--group", group)
    before = listed()
    cluster.invoke("cluster", "disk", "candidates", "--node", node, *ssh)

    # Nothing is submitted with credentials that do not open a session, or for a node that has only
    # a hardware record and no monitor.
    wrong = cluster.root / "wrong-password"
    wrong.write_text("not-the-password\n")
    wrong.chmod(0o600)
    cluster.invoke("cluster", "disk", "add", *target, "--file", "--capacity", str(64 * 1024 ** 2),
                   "--password-file", str(wrong), expected_exit=2)
    cluster.invoke("cluster", "node", "add", "--id", "701", "--rack", rack, "--host", "192.0.2.71")
    cluster.invoke("cluster", "disk", "add", "--node", "701", "--group", group, "--file", *ssh, expected_exit=2)
    cluster.invoke("cluster", "node", "remove", "--id", "701")
    assert listed() == before

    added = cluster.invoke("cluster", "disk", "add", *target, "--file", "--capacity", str(64 * 1024 ** 2),
                           "--wait", "120", *ssh).splitlines()
    operation = added[0].removeprefix("operation ")
    assert added[0].startswith("operation ") and added[-1].endswith(": registered"), added
    (new,) = listed() - before
    assert new[:3] == (rack, node, group), new
    disk = new[3]
    # The same operation with another input is refused; with the same input it is the same disk.
    cluster.invoke("cluster", "disk", "add", *target, "--file", "--capacity", str(128 * 1024 ** 2),
                   "--operation", operation, *ssh, expected_exit=2)
    cluster.invoke("cluster", "disk", "add", *target, "--file", "--capacity", str(64 * 1024 ** 2),
                   "--operation", operation, "--wait", "120", *ssh)
    assert listed() == before | {new}
    assert ": registered" in cluster.invoke("cluster", "disk", "status", "--node", node,
                                            "--operation", operation, *ssh)
    # Group 0 holds the disk with its backing record, as an admission through the Web console leaves it.
    api = f"/api/nodes/{node}/disk-groups/{group}/disks/{disk}"
    backing = request(cluster.endpoint(0), f"{api}/backing")
    assert backing["version"] == 2 and backing["operation_id"] == operation and not backing["removed"], backing
    assert backing["physical_backing"]["capacity_bytes"] == str(64 * 1024 ** 2), backing

    def same_as_web(state, revision):
        web = request(cluster.endpoint(1), f"{api}/lifecycle")
        seen = "removed" if web["removed"] else "offline" if web["offline"] else "registered"
        assert (seen, web["disk_revision"]) == (state, revision), (web, state, revision)

    state, revision, _ = disk_status(cluster, disk)
    assert state == "registered" and revision, (state, revision)
    same_as_web(state, revision)
    # A revision that is not the current one changes nothing.
    cluster.invoke("cluster", "disk", "offline", "--disk", disk, "--revision", str(int(revision) + 1),
                   expected_exit=2)
    assert disk_status(cluster, disk)[:2] == (state, revision)
    cluster.invoke("cluster", "disk", "offline", "--disk", disk, "--revision", revision)
    state, offline, _ = disk_status(cluster, disk)
    assert state == "offline" and offline != revision, (state, offline)
    same_as_web(state, offline)

    # A removal is not carried out without its confirmation, nor before the node's services left the disk.
    cluster.invoke("cluster", "disk", "remove", "--disk", disk, "--revision", offline, expected_exit=1)
    deadline = time.monotonic() + 60
    while disk_status(cluster, disk)[2]:
        assert time.monotonic() < deadline, disk_status(cluster, disk)
        time.sleep(1)
    removed = cluster.invoke("cluster", "disk", "remove", "--disk", disk, "--revision", offline, "--yes")
    removal = removed.splitlines()[-1].removeprefix("removal operation ")
    state, revision, details = disk_status(cluster, disk)
    assert (state, revision) == ("removed", None) and f"removal operation {removal}" in details, details
    same_as_web(state, None)
    assert listed() == before
    candidates = cluster.invoke("cluster", "disk", "candidates", "--node", node, *ssh)
    assert any(line.startswith("removed\t") and f"disk {disk}" in line for line in candidates.splitlines()), candidates

    # Added again it is Offline with its id; Online is complete when the owner of its group verified it.
    cluster.invoke("cluster", "disk", "re-add", "--disk", disk, "--removal-operation", "another-removal",
                   *ssh, expected_exit=2)
    cluster.invoke("cluster", "disk", "re-add", "--disk", disk, "--removal-operation", removal, *ssh)
    state, revision, _ = disk_status(cluster, disk)
    assert state == "offline" and revision, (state, revision)
    same_as_web(state, revision)
    assert listed() == before | {new}
    online = cluster.invoke("cluster", "disk", "online", "--disk", disk, "--revision", revision,
                            "--wait", "120", *ssh)
    assert online.strip().endswith(" complete"), online
    state, revision, _ = disk_status(cluster, disk)
    assert state == "registered", state
    same_as_web(state, revision)

    # Every node of the one machine takes a disk of its own. Each record names its node, all name the
    # same physical host, and each disk holds the reservation of its resource on that host.
    admitted = {operation: node}
    for _, other, other_group in (line.split("\t")[:3]
                                  for line in cluster.invoke("cluster", "disk-group", "list").splitlines()):
        if other != node and other not in admitted.values():
            lines = cluster.invoke("cluster", "disk", "add", "--node", other, "--group", other_group, "--file",
                                   "--capacity", str(64 * 1024 ** 2), "--wait", "120", *ssh).splitlines()
            assert lines[-1].endswith(": registered"), lines
            admitted[lines[0].removeprefix("operation ")] = other
    assert len(admitted) == 3, admitted
    records, reservations = group_zero(cluster, "/hw/disk-storage/"), group_zero(cluster, "/hw/disk-resource/")
    hosts = set()
    for admission, owner in admitted.items():
        (record,) = [value for value in records if value["operation_id"] == admission]
        assert record["version"] == 2 and str(record["node_id"]) == owner and not record["removed"], record
        hosts.add(record["physical_backing"]["physical_host_id"])
        (reserved,) = [value for value in reservations if value["operation_id"] == admission]
        assert reserved["physical_backing"] == record["physical_backing"], (reserved, record)
    assert len(hosts) == 1, hosts

    # A file the monitor finds on the node that was not supplied to it is listed and cannot be added.
    container = next(name for name in cluster.servers if json.loads(
        cluster.command("exec", name, "cat", "/opt/crowdb/data/node-binding.json"))["node_id"] == int(node))
    stray = "/opt/crowdb/data/disks/not-supplied.img"
    cluster.command("exec", "--user", "crowdb", container, "truncate", "-s", str(64 * 1024 ** 2), stray)
    try:
        found = cluster.invoke("cluster", "disk", "candidates", "--node", node, *ssh).splitlines()
        (line,) = [line for line in found if line.startswith("device\t") and stray in line]
        assert "cannot be added" in line, line
        members = listed()
        cluster.invoke("cluster", "disk", "add", *target, "--device", stray, "--resource", "file:0:0",
                       "--initialize", *ssh, expected_exit=2)
        assert listed() == members
    finally:
        cluster.command("exec", "--user", "crowdb", container, "rm", "--", stray)
    cluster.extra_environment = {}


def group_zero(cluster, prefix):
    """The records Group 0 holds under `prefix`."""
    lines = cluster.invoke("paxos-kv", "data", "scan", "--store", "0", "--group", "0", "--prefix", prefix)
    return [json.loads(line.split("  ", 1)[1]) for line in lines.splitlines() if line.startswith(prefix)]


def logical(cluster):
    cluster.invoke("paxos-kv", "store", "add", "--id", "9", "--nodes", "1")
    stores = cluster.invoke("paxos-kv", "store", "list", endpoint=cluster.endpoint(1))
    assert any(line.split()[0] == "9" for line in stores.splitlines() if line.split()), stores
    for group in (90, 91):
        cluster.invoke("paxos-kv", "group", "add", "--store", "9", "--group", str(group),
                       "--replica-id", str(group * 10), "--nodes", "1")
    groups = cluster.invoke("paxos-kv", "group", "list", "--store", "9", endpoint=cluster.endpoint(2))
    assert "90" in groups and "91" in groups, groups
    cluster.invoke("paxos-kv", "data", "put", "--store", "9", "--group", "90", "--key", "witness", "--value", "owned")
    assert "owned" in cluster.invoke("paxos-kv", "data", "get", "--store", "9", "--group", "90", "--key", "witness")
    replica_roots(cluster)
    replicas(cluster)
    cluster.invoke("paxos-kv", "group", "remove", "--store", "9", "--group", "91")
    groups = cluster.invoke("paxos-kv", "group", "list", "--store", "9")
    assert "90" in groups and "91" not in groups, groups
    cluster.invoke("paxos-kv", "store", "remove", "--id", "9")
    stores = cluster.invoke("paxos-kv", "store", "list")
    assert not any(line.split()[0] == "9" for line in stores.splitlines() if line.split()), stores


def replica_roots(cluster):
    """Select a retained root on replica 900 and observe its original journal catch up."""
    group = ("--store", "9", "--group", "90")
    roots = ("paxos-kv", "replica", "roots", *group, "--replica", "900")

    def replica(origin):
        return next((g for s in request(origin, "/topology")["stores"] if s["store_id"] == 9
                     for g in s["groups"] if g["group_id"] == 90 and g["local_replica_id"] == 900), None)

    owner = next(origin for origin in cluster.origins if replica(origin))
    coverage = []
    for value in ("checkpoint", "journal"):
        cluster.invoke("paxos-kv", "data", "put", *group, "--key", "root-test", "--value", value)
        coverage.append(request(owner, "/stores/9/groups/90/flush", {"persistent": True})["durable_slot"])
    assert coverage[0] < coverage[1], coverage
    rows = [line.split() for line in cluster.invoke(*roots, "list").splitlines()
            if line.split() and line.split()[0].isdigit()]
    matching = [row[0] for row in rows if int(row[1]) == coverage[0]]
    assert matching, (coverage, rows)
    sequence = matching[-1]
    assert cluster.invoke(*roots, "check", sequence).strip() == f"root {sequence} is healthy"
    assert cluster.invoke(*roots, "set-latest", sequence).strip() == f"replica 900 restarted from root {sequence}"
    wait(lambda: replica(owner), lambda g: g and g["read_state"]["contiguous_applied"] >= coverage[1],
         "replica 900 applies the journal suffix", seconds=30)
    assert "journal" in cluster.invoke("paxos-kv", "data", "get", *group, "--key", "root-test")


def replicas(cluster):
    """A replica is added and removed by operations the leader of Group 0 carries out."""
    group = ("--store", "9", "--group", "90")
    add = ("paxos-kv", "replica", "add", *group, "--node", "2")
    # Group 0 gives the ids: the group began at 900, and an id is given out once.
    added = cluster.invoke(*add)
    assert added.strip() == "added replica 901 to group 90 in store 9", added
    # The operation has ended: there is nothing to cancel or to try again.
    cluster.invoke("paxos-kv", "replica", "cancel", *group, expected_exit=2)
    cluster.invoke("paxos-kv", "replica", "retry", *group, expected_exit=2)
    removed = cluster.invoke("paxos-kv", "replica", "remove", *group, "--replica-id", "901")
    assert removed.strip() == "removed replica 901 from group 90 in store 9", removed

    # The command that submitted an addition is interrupted at its first line of progress. The
    # addition is Group 0's and goes on.
    command = cluster.arguments(*add)
    process = subprocess.Popen(command, env=cluster.environment(), stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, text=True)
    try:
        seen = []
        while not (seen and seen[-1].startswith("[")):
            line = process.stderr.readline()
            assert line, ("the command ended before it reported progress", seen, process.poll())
            seen.append(line)
        process.send_signal(signal.SIGINT)
        process.wait(timeout=30)
    finally:
        process.kill()
        process.wait()
    assert process.returncode != 0, seen
    # The same command again follows the operation while it is in progress. Once the operation has
    # ended, the node holds the replica and the command says so.
    again = subprocess.run(command, env=cluster.environment(), capture_output=True, text=True, timeout=210)
    if again.returncode == 0:
        assert again.stdout.strip() == "added replica 902 to group 90 in store 9", again.stdout + again.stderr
    else:
        assert again.returncode == 2 and "already exists" in again.stderr, again.stdout + again.stderr
    removed = cluster.invoke("paxos-kv", "replica", "remove", *group, "--replica-id", "902")
    assert removed.strip() == "removed replica 902 from group 90 in store 9", removed


def data(cluster):
    prefix = "cli-data/" + cluster.run_id
    for suffix in ("a", "b"):
        cluster.invoke("paxos-kv", "data", "put", "--store", "0", "--group", "0",
                       "--key", prefix + suffix, "--value", suffix)
    scanned = cluster.invoke("paxos-kv", "data", "scan", "--store", "0", "--group", "0",
                             "--prefix", prefix, endpoint=cluster.endpoint(2))
    assert prefix + "a" in scanned and prefix + "b" in scanned, scanned
    for suffix in ("a", "b"):
        cluster.invoke("paxos-kv", "data", "delete", "--store", "0", "--group", "0", "--key", prefix + suffix)
        assert "not found" in cluster.invoke("paxos-kv", "data", "get", "--store", "0", "--group", "0",
                                             "--key", prefix + suffix, endpoint=cluster.endpoint(1))
