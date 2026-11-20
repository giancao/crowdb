# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Retained CLI metadata and data semantics against normal admitted nodes."""

import json
import signal
import subprocess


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
    replicas(cluster)
    cluster.invoke("paxos-kv", "group", "remove", "--store", "9", "--group", "91")
    groups = cluster.invoke("paxos-kv", "group", "list", "--store", "9")
    assert "90" in groups and "91" not in groups, groups
    cluster.invoke("paxos-kv", "store", "remove", "--id", "9")
    stores = cluster.invoke("paxos-kv", "store", "list")
    assert not any(line.split()[0] == "9" for line in stores.splitlines() if line.split()), stores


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
