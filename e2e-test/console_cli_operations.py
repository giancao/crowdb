# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Retained CLI metadata and data semantics against normal admitted nodes."""

import json
import signal
import subprocess
import time
import urllib.error
import urllib.request

from fixture import HTTP, request, wait


def observation(cluster):
    obsolete = cluster.root / "obsolete-console.toml"
    obsolete.write_text("invalid legacy configuration")
    cluster.extra_environment = {"CROWDB_CLI_STATE": str(obsolete)}
    for index in range(3):
        endpoint = cluster.endpoint(index)
        status = json.loads(cluster.invoke("cluster", "status", "--json", endpoint=endpoint))
        observed_id = status["observation"]["cluster_id"]
        assert observed_id == cluster.cluster_id, (endpoint, observed_id, cluster.cluster_id)
        # Status reports a snapshot, including temporary degradation during
        # automatic range transitions. Require readiness within the original budget.
        if status["phase"] != "ready":
            cluster.check_ready(endpoint=endpoint)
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



def chunks(cluster):
    """The four read-only chunk queries agree with the Web console and report an owner that cannot answer."""
    cluster.invoke("s3", "bucket", "put", "cli-chunks")
    cluster.invoke("s3", "object", "put", "cli-chunks", "witness", "--text", "chunk-query-" + cluster.run_id)

    listed, after = [], None
    while True:
        page = json.loads(cluster.invoke("chunk", "list", "--json", "--limit", "256",
                                         *(("--after", after) if after else ())))
        assert not page["failures"] and page["owners"] == 3, page
        listed += page["chunks"]
        after = page["next"]
        if not after:
            break
    # Wal, BtreePage, PageIndex and Stream chunks belong to the services; 5 and 6 hold S3 objects.
    s3 = [chunk["id_hex"] for chunk in listed if chunk["chunk_type"] in (5, 6)]
    assert s3, [(chunk["id_hex"], chunk["chunk_type"]) for chunk in listed]
    target = s3[0]
    shown = cluster.invoke("chunk", "list", "--limit", "256")
    assert "owners 3, next" in shown and target in shown or len(listed) > 256, shown

    detail = json.loads(cluster.invoke("chunk", "get", target, "--json"))
    web = request(cluster.endpoint(1), f"/api/chunks/{target}")
    assert detail["chunk"]["id_hex"] == target and detail["chunk"]["strips"] == web["chunk"]["strips"], (detail, web)
    shown = cluster.invoke("chunk", "get", target, endpoint=cluster.endpoint(2))
    assert shown.startswith("chunk " + target) and "\nstrip " in shown and " disk " in shown, shown

    owners = {}
    for layer in ("service", "storage"):
        owners[layer] = json.loads(cluster.invoke("chunk", "hash-slots", "--layer", layer, "--view", "bitmap",
                                                  "--json"))["owners"]
        assert len(owners[layer]) == 1024, (layer, len(owners[layer]))
        assert ": 1024 hash slots" in cluster.invoke("chunk", "hash-slots", "--layer", layer, "--view", "bitmap")
    instance = owners["service"][0]
    window = json.loads(cluster.invoke("chunk", "hash-slots", "--layer", "service", "--instance-id", instance,
                                       "--limit", "100", "--json"))
    assert window["assigned"] and window["owned_count"] == owners["service"].count(instance), window
    assert window["hash_slots"][0] == 0, window

    # The chunk record lives in the storage group that owns its hash slot and decodes its CCHK v3 metadata.
    matched, owner_group = None, None
    for owner in sorted(set(owners["storage"])):
        store, group = owner.split("/")
        start = None
        while matched is None:
            page = json.loads(cluster.invoke("chunk", "list", "--store", store, "--group", group, "--json",
                                             "--limit", "256", *(("--start-after", start) if start else ())))
            matched = next((item for item in page["items"] if item["chunk_id"] == target), None)
            if matched is not None:
                owner_group = (store, group)
                break
            start = page["next_start_after"]
            if not start:
                break
    assert matched is not None, ("no storage group lists the chunk record", target, sorted(set(owners["storage"])))
    assert matched["chunk_type"] in (5, 6), matched
    assert matched["state"] is not None and matched["capacity"] and matched["strip_count"] >= 1, matched
    group_text = cluster.invoke("chunk", "list", "--store", owner_group[0], "--group", owner_group[1], "--limit", "256")
    assert target in group_text and "(undecodable record" not in group_text, group_text

    # A frozen ChunkDB keeps its registration but cannot answer within the owner deadline.
    victim = cluster.servers[0]
    node = json.loads(cluster.command("exec", victim, "cat", "/opt/crowdb/data/node-binding.json"))["node_id"]
    service = next(item["id"] for item in request(cluster.endpoint(0), "/api/servers")
                   if item["node_id"] == node and item["service_type"] == "chunkdb")
    status = json.loads(cluster.command("exec", victim, "cat", "/opt/crowdb/run/status/monitor.json"))
    pid = str(status["services"][service]["pid"])
    cluster.command("exec", victim, "sh", "-c", 'kill -STOP "$1"', "freeze", pid)
    try:
        partial = json.loads(cluster.invoke("chunk", "list", "--json", "--limit", "1", expected_exit=2))
    finally:
        cluster.command("exec", victim, "sh", "-c", 'kill -CONT "$1"', "thaw", pid)
    assert partial["next"] is None and len(partial["failures"]) == 1, partial
    assert partial["failures"][0]["owner"] and partial["failures"][0]["error"], partial
    assert "the list is partial" in cluster.last_stderr, cluster.last_stderr

    def answered():
        try:
            return not json.loads(cluster.invoke("chunk", "list", "--json", "--limit", "1"))["failures"]
        except AssertionError:
            return False
    wait(answered, bool, "the thawed ChunkDB answers the list again", seconds=60)


def unreachable_member(cluster):
    """Freeze one voter, remove it by CLI, and observe cleanup when its node returns."""
    store, group = "9", "90"
    args = ("--store", store, "--group", group)
    cluster.invoke("paxos-kv", "store", "add", "--id", store, "--nodes", "1,2,4")
    cluster.invoke("paxos-kv", "group", "add", *args, "--replica-id", "900", "--nodes", "1,2,4")
    cluster.invoke("paxos-kv", "data", "put", *args, "--key", "witness", "--value", "chosen")

    def membership():
        [record] = group_zero(cluster, "/kv/members/9/90")
        return record

    def local_groups():
        return [g for s in request(cluster.origins[3], "/topology")["stores"] if s["store_id"] == 9
                for g in s.get("groups", []) if g["group_id"] == 90]

    [target] = local_groups()
    replica = target["local_replica_id"]
    before = membership()
    cluster.invoke("paxos-kv", "replica", "remove", "--store", "0", "--group", "0",
                   "--replica-id", "1", "--unreachable", expected_exit=2)
    cluster.control({"action": "pause", "node": 3})
    try:
        removed = cluster.invoke("paxos-kv", "replica", "remove", *args, "--replica-id", str(replica), "--unreachable")
        assert removed.strip() == f"removed replica {replica} from group 90 in store 9", removed
        assert "2 voters remaining. Tolerated voter failures: 0." in cluster.last_stderr
        after = membership()
        assert after["epoch"] == before["epoch"] + 1 and after["installation"]["state"] == "ready", after
        assert after["members"] == [m for m in before["members"] if m["replica_id"] != replica], after
        [operation] = group_zero(cluster, "/kv/operation/9/90")
        assert operation["state"] == "succeeded" and operation["kind"]["remove_replica"]["unreachable"], operation
        assert "chosen" in cluster.invoke("paxos-kv", "data", "get", *args, "--key", "witness")
    finally:
        cluster.control({"action": "unpause", "node": 3})
    wait(local_groups, lambda groups: not groups, "the returned voter is removed from its node", seconds=60)
    assert membership() == after


def group_deletion(cluster):
    """A Web deletion waits for an offline former voter and resumes via CLI."""
    group = ("--store", "9", "--group", "92")
    cluster.invoke("paxos-kv", "store", "add", "--id", "9", "--nodes", "1,2,4")
    cluster.invoke("paxos-kv", "group", "add", *group, "--replica-id", "920", "--nodes", "1,2,4")
    path = "/api/stores/9/groups/92"
    [before] = group_zero(cluster, "/kv/members/9/92")
    [old] = [m for m in before["members"] if m["node_id"] == 4]
    cluster.control({"action": "pause", "node": 3})
    try:
        cluster.invoke("paxos-kv", "replica", "remove", *group, "--replica-id", str(old["replica_id"]), "--unreachable")
        [ready] = group_zero(cluster, "/kv/members/9/92")
        url = f"http://{cluster.addresses[0]}:6135" + path
        try:
            with HTTP.open(urllib.request.Request(url, method="DELETE"), timeout=30) as response:
                raise AssertionError(f"offline replica deletion returned {response.status}")
        except urllib.error.HTTPError as error:
            body = json.load(error)
            assert error.code == 409 and "waiting for replica cleanup" in body["error"], (error.code, body)
        assert group_zero(cluster, "/kv/members/9/92") == [ready]
        view = cluster.api(path)
        assert view["group_id"] == 92 and view["membership_epoch"] == ready["epoch"], view
        cluster.invoke("paxos-kv", "replica", "add", *group, "--node", "3", expected_exit=2)
        [claim] = group_zero(cluster, "/kv/operation/9/92")
        assert [4, old["replica_id"]] in claim["deleting_replicas"]
        assert [4, old["replica_id"]] not in claim["confirmed"]
    finally:
        cluster.control({"action": "unpause", "node": 3})
    cluster.invoke("paxos-kv", "group", "remove", *group)
    for prefix in ("/kv/group/9/92", "/kv/members/9/92", "/kv/operation/9/92", "/kv/next_replica/9/92", "/kv/replica/9/92/"):
        assert not group_zero(cluster, prefix), prefix
    for origin in cluster.origins:
        for store in request(origin, "/topology")["stores"]:
            if store["store_id"] == 9:
                assert all(g["group_id"] != 92 for field in ("groups", "damaged_groups")
                           for g in store.get(field, [])), (origin, store)


def recorded_install(cluster, *, web_controls=False):
    """Resume ordinary Add/Remove through CLI from a durable Installing record with no operation."""
    group = ("--store", "9", "--group", "91")
    system = ("--store", "0", "--group", "0")
    membership_key = "/kv/members/9/91"
    operation_key = "/kv/operation/9/91"
    cluster.invoke("paxos-kv", "store", "add", "--id", "9", "--nodes", "1,2,4")
    cluster.invoke("paxos-kv", "group", "add", *group, "--replica-id", "910", "--nodes", "1,2")
    cluster.invoke("paxos-kv", "data", "put", *group, "--key", "witness", "--value", "chosen")
    [pair] = group_zero(cluster, membership_key)
    add = ("paxos-kv", "replica", "add", *group, "--node", "4")
    cluster.invoke(*add)
    [trio] = group_zero(cluster, membership_key)
    [joined] = [member for member in trio["members"] if member["node_id"] == 4]
    remove = ("paxos-kv", "replica", "remove", *group, "--replica-id", str(joined["replica_id"]))
    target = cluster.origins[3]

    def web_control(verb, conflict=None):
        url = f"http://{cluster.addresses[0]}:6135/api/stores/9/groups/91/change/{verb}"
        try:
            with HTTP.open(urllib.request.Request(url, method="POST"), timeout=10) as reply:
                assert conflict is None and reply.status == 204 and not reply.read()
        except urllib.error.HTTPError as error:
            detail = json.load(error)["error"]
            assert conflict and error.code == 409 and conflict in detail, (error.code, detail)

    def write_membership(record):
        cluster.invoke("paxos-kv", "data", "put", *system, "--key", membership_key,
                       "--value", json.dumps(record, separators=(",", ":")))

    def check_resume(before, members, wrong, matching, *, refuse=False):
        # Recreate the coordinator's durable cut in this private fixture.
        # The Add has physically installed everywhere; Remove has not installed yet.
        cluster.invoke("paxos-kv", "data", "delete", *system, "--key", operation_key)
        installing = dict(before, epoch=before["epoch"] + 1, members=members,
                          installation={"state": "installing", "previous_members": before["members"]})
        write_membership(installing)
        cluster.invoke(*wrong, expected_exit=2)
        assert group_zero(cluster, membership_key) == [installing]
        assert not group_zero(cluster, operation_key)
        if refuse:
            # The members already installed this epoch. A different explicit boundary
            # gets a real 409 from the node and stops the original operation.
            write_membership(dict(installing, boundary_slot=(installing.get("boundary_slot") or 0) + 1))
            cluster.invoke(*matching, expected_exit=2)
            [stopped] = group_zero(cluster, operation_key)
            assert stopped["state"] == "stopped" and "409" in stopped["error"], stopped
            if web_controls:
                web_control("cancel", "recorded and can only be completed")
            else:
                cluster.invoke("paxos-kv", "replica", "cancel", *group, expected_exit=2)
            assert group_zero(cluster, operation_key) == [stopped]
            write_membership(installing)
            if web_controls:
                web_control("retry")
                wait(lambda: group_zero(cluster, operation_key),
                     lambda rows: rows and rows[0]["state"] == "succeeded", "retried Web operation")
            else:
                cluster.invoke("paxos-kv", "replica", "retry", *group)
        else:
            cluster.invoke(*matching)
        [ready] = group_zero(cluster, membership_key)
        assert ready["members"] == members and ready["epoch"] == installing["epoch"], ready
        assert ready["installation"]["state"] == "ready", ready
        [operation] = group_zero(cluster, operation_key)
        assert operation["state"] == "succeeded", operation
        if refuse:
            assert (operation["id"], operation["replica_id"]) == (stopped["id"], joined["replica_id"]), operation
        cluster.invoke(*matching, expected_exit=2)
        assert group_zero(cluster, membership_key) == [ready]
        return ready

    cluster.invoke("paxos-kv", "data", "delete", *system, "--key", f"/kv/replica/9/91/{joined['replica_id']}")
    grown = check_resume(pair, trio["members"], ("paxos-kv", "replica", "add", *group, "--node", "3"), add, refuse=True)
    request(target, "/stores/9/groups/91/step-down", {"reason": "resume removal at the Installing cut"})
    shrunk = check_resume(grown, pair["members"], ("paxos-kv", "replica", "remove", *group, "--replica-id", "910"), remove)
    # Hold the target before the change can enter Installing. Release it only
    # after Group 0 has accepted the cancellation, so rollback can reach it.
    processes = []
    def start_command(*arguments):
        process = subprocess.Popen(cluster.arguments(*arguments), env=cluster.environment(),
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        processes.append(process)
        return process

    target_index = cluster.node_ids.index(4)
    cluster.control({"action": "pause", "node": target_index})
    try:
        try:
            addition = start_command(*add)
            [pending] = wait(lambda: group_zero(cluster, operation_key),
                             lambda rows: rows and rows[0]["state"] in ("submitted", "running"),
                             "the CLI addition is in progress before Installing")
            assert group_zero(cluster, membership_key) == [shrunk]
            if web_controls:
                web_control("retry", "the operation is not stopped")
                web_control("cancel")
            else:
                cancellation = start_command("paxos-kv", "replica", "cancel", *group)
            wait(lambda: group_zero(cluster, operation_key),
                 lambda rows: rows and rows[0]["id"] == pending["id"]
                 and (rows[0]["state"] == "cancelled"
                      or rows[0].get("waiting", "").startswith("cancelling")),
                 "Group 0 executor observes cancellation before Installing")
        finally:
            cluster.control({"action": "unpause", "node": target_index})
        completed = [(addition, 2)] if web_controls else [(cancellation, 0), (addition, 2)]
        for command, code in completed:
            out, err = command.communicate(timeout=45)
            assert command.returncode == code, (out, err)
        [cancelled] = group_zero(cluster, operation_key)
        assert (cancelled["id"], cancelled["state"]) == (pending["id"], "cancelled"), cancelled
        assert group_zero(cluster, membership_key) == [shrunk]
        if web_controls:
            web_control("retry", "no operation is in progress")
            web_control("cancel", "no operation is in progress")
    finally:
        for process in processes:
            process.kill()
            process.wait()
    local = [g for s in request(target, "/topology")["stores"] if s["store_id"] == 9
             for g in s.get("groups", []) if g["group_id"] == 91]
    assert not local, local
    assert "chosen" in cluster.invoke("paxos-kv", "data", "get", *group, "--key", "witness")


def healthy_migration(cluster):
    group = ("--store", "9", "--group", "93")
    key = "/kv/members/9/93"
    cluster.invoke("paxos-kv", "store", "add", "--id", "9", "--nodes", "1,2,3,4")
    cluster.invoke("paxos-kv", "group", "add", *group, "--replica-id", "930", "--nodes", "1,2,3")
    cluster.invoke("paxos-kv", "data", "put", *group, "--key", "witness", "--value", "chosen")
    [before] = group_zero(cluster, key)
    assert before["installation"]["state"] == "ready"
    # Fail the first addition before the target can catch up. The old voters
    # retain authority and the confirmed witness throughout that interruption.
    target = cluster.node_ids.index(4)
    cluster.control({"action": "pause", "node": target})
    try:
        cluster.invoke("paxos-kv", "replica", "add", *group, "--node", "4", expected_exit=2)
        assert group_zero(cluster, key) == [before]
        assert "chosen" in cluster.invoke("paxos-kv", "data", "get", *group, "--key", "witness")
    finally:
        cluster.control({"action": "unpause", "node": target})
    pending = group_zero(cluster, "/kv/operation/9/93")
    if pending and pending[0]["state"] == "stopped":
        cluster.invoke("paxos-kv", "replica", "retry", *group)
    else:
        cluster.invoke("paxos-kv", "replica", "add", *group, "--node", "4")
    [grown] = group_zero(cluster, key)
    assert grown["installation"]["state"] == "ready" and grown["epoch"] == before["epoch"] + 1, grown
    assert {m["node_id"] for m in grown["members"] if m["voting"]} == {1, 2, 3, 4}, grown
    for index, old_node in enumerate([1, 2, 3]):
        old = next(m["replica_id"] for m in grown["members"] if m["node_id"] == old_node)
        cluster.invoke("paxos-kv", "replica", "remove", *group, "--replica-id", str(old))
        if index:
            remaining = "2 voters" if index == 1 else "1 voter"
            assert f"{remaining} remaining. Tolerated voter failures: 0." in cluster.last_stderr
        [ready] = group_zero(cluster, key)
        assert ready["installation"]["state"] == "ready" and ready["epoch"] == grown["epoch"] + index + 1, ready
        assert {m["node_id"] for m in ready["members"] if m["voting"]} == set(range(old_node + 1, 5)), ready
        assert "chosen" in cluster.invoke("paxos-kv", "data", "get", *group, "--key", "witness")


def system_member_fault(cluster, *, leader):
    group = ("--store", "9", "--group", "94")
    cluster.invoke("paxos-kv", "store", "add", "--id", "9", "--nodes", "1,2,3")
    cluster.invoke("paxos-kv", "group", "add", *group, "--replica-id", "940", "--nodes", "1,2,3")
    cluster.invoke("paxos-kv", "data", "put", *group, "--key", "witness", "--value", "chosen")

    def local(index, store, gid):
        return next(g for s in request(cluster.origins[index], "/topology")["stores"] if s["store_id"] == store
                    for g in s["groups"] if g["group_id"] == gid)

    system = [local(i, 0, 0) for i in range(3)]
    victim = next(i for i, g in enumerate(system) if g["leader_id"] and (g["local_replica_id"] == g["leader_id"]) == leader)
    replica = local(victim, 9, 94)["local_replica_id"]
    live = [i for i in range(3) if i != victim]
    web_by_node = [f"http://{address}:6135" for address in cluster.addresses]
    web = [web_by_node[i] for i in live]
    identity = request(web[0], "/api/cluster/target")["cluster_id"]
    witness_path = "/api/stores/9/groups/94/kv/get?key=witness"
    witness = request(web[0], witness_path)
    assert witness["value_utf8"] == "chosen", witness
    if leader:
        cluster.control({"action": "pause", "node": victim})
    else:
        cluster.command("stop", "--time", "2", cluster.servers[victim])
    try:
        for origin in web:
            wait(lambda: request(origin, "/api/cluster/target"), lambda row: row["cluster_id"] == identity,
                 "healthy Web confirms the bound UUID", seconds=60)
        cluster.invoke("paxos-kv", "replica", "remove", *group, "--replica-id", str(replica), "--unreachable", endpoint=web[0])
        assert "2 voters remaining. Tolerated voter failures: 0." in cluster.last_stderr
        survivors = [local(i, 9, 94) for i in live]
        voters = {g["local_replica_id"] for g in survivors}
        assert len(voters) == 2 and replica not in voters
        for g in survivors:
            assert {g["local_replica_id"]} | {r["id"] for r in g["remotes"] if r["voting"]} == voters, g
        after = cluster.api(witness_path, node=live[0])
        assert after["value_utf8"] == witness["value_utf8"] and after["revision"] == witness["revision"], after
    finally:
        if leader:
            cluster.control({"action": "unpause", "node": victim})
        else:
            cluster.command("start", cluster.servers[victim])
        def restored_member_ready():
            if not request(cluster.origins[victim], "/topology")["stores"]:
                return False
            membership = "/api/stores/0/groups/0/kv/get?key=%2Fkv%2Fmembers%2F9%2F94"
            return request(web_by_node[victim], membership)["found"]

        wait(restored_member_ready, bool, "restored voter serves a linearizable Group 0 read", seconds=60)
    [ready] = group_zero(cluster, "/kv/members/9/94")
    assert ready["installation"]["state"] == "ready" and len(ready["members"]) == 2, ready
    assert all(m["replica_id"] != replica for m in ready["members"]), ready
    assert "chosen" in cluster.invoke("paxos-kv", "data", "get", *group, "--key", "witness")


def group_zero_survivor(cluster):
    """A direct retry at the original epoch cannot turn a survivor into a new quorum."""
    system = ("--store", "0", "--group", "0")
    origins = cluster.origins[:3]
    cluster_id = cluster.api("/api/cluster/target")["cluster_id"]
    # Bootstrap alone predates the first complete membership record.
    old = request(origins[2], "/system/install-evidence")["replica_id"]
    cluster.invoke("paxos-kv", "replica", "remove", *system, "--replica-id", str(old))
    cluster.invoke("paxos-kv", "replica", "add", *system, "--node", str(cluster.node_ids[2]))
    [ready] = group_zero(cluster, "/kv/members/0/0")
    assert ready["installation"]["state"] == "ready" and sum(m["voting"] for m in ready["members"]) == 3, ready
    cluster.invoke("paxos-kv", "data", "put", *system, "--key", "witness", "--value", "confirmed")

    def resume(participants, expected):
        args = [str(cluster.bundle / "crowdb-cli"), "paxos-kv", "resume-group-zero",
                "--cluster-id", cluster_id, "--epoch", str(ready["epoch"])]
        for origin in participants:
            args.extend(["--kv-node", origin])
        result = subprocess.run(args, env=cluster.environment(), capture_output=True, text=True, timeout=45)
        with (cluster.artifacts / "group-zero-resume.log").open("a") as log:
            log.write(f"{len(participants)} origins, exit {result.returncode}\n{result.stdout}{result.stderr}")
        assert result.returncode == expected, (result.stdout, result.stderr)
        return result

    assert "Ready" in resume(origins, 0).stdout
    def hosted_group(origin):
        return next(g for s in request(origin, "/topology")["stores"] if s["store_id"] == 0
                    for g in s["groups"] if g["group_id"] == 0)
    system_groups = [hosted_group(origin) for origin in origins]
    index = next(i for i, g in enumerate(system_groups) if g["leader_id"] and g["local_replica_id"] != g["leader_id"])
    before = request(origins[index], "/system/install-evidence")
    stopped = [node for i, node in enumerate(cluster.servers[:3]) if i != index]
    cluster.command("stop", "--time", "1", *stopped)
    try:
        assert "complete set of participants" in resume([origins[index]], 2).stderr
        resume(origins, 2)
        after = request(origins[index], "/system/install-evidence")
        assert (after["epoch"], after["members"]) == (before["epoch"], before["members"])
    finally:
        cluster.command("start", *stopped)
        for origin in origins:
            wait(lambda: request(origin, "/topology"), lambda row: bool(row["stores"]), "returning voter", seconds=60)
    assert "confirmed" in cluster.invoke("paxos-kv", "data", "get", *system, "--key", "witness")
