# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""A second CLI completes a readable Group 0 installation after its coordinator exits."""

import json
import signal
import subprocess
from urllib.parse import quote

from fixture import request, wait


def readable_install(cluster):
    system = ("--store", "0", "--group", "0")
    key = "/kv/members/0/0"
    path = "/api/stores/0/groups/0/kv/get?key=" + quote(key, safe="")
    target = cluster.node_ids[3]

    def membership():
        return json.loads(request(f"http://{cluster.addresses[0]}:6135", path)["value_utf8"])

    def change(*args):
        return ("paxos-kv", "replica", *args, *system)

    # Bootstrap predates the first recorded boundary. Establish one before
    # using the lease wait as the cut after registration and before install.
    old = request(cluster.origins[2], "/system/install-evidence")["replica_id"]
    cluster.invoke(*change("remove", "--replica-id", str(old)))
    cluster.invoke(*change("add", "--node", str(cluster.node_ids[2])))
    cluster.invoke("paxos-kv", "data", "put", *system, "--key", "witness", "--value", "chosen")
    witness_path = "/api/stores/0/groups/0/kv/get?key=witness"
    witness = cluster.api(witness_path)

    def interrupt_and_repeat(action, args):
        before = membership()
        assert before["installation"]["state"] == "ready" and before["boundary_slot"] is not None
        logfile = cluster.artifacts / f"group-zero-{action}-coordinator.log"
        with logfile.open("w") as log, subprocess.Popen(
                cluster.arguments(*args), env=cluster.environment(), stdout=log, stderr=log) as first:
            paused = False
            try:
                def progress():
                    lines = logfile.read_text()
                    assert first.poll() is None, lines
                    return lines
                wait(progress, lambda lines: "waiting for the lease" in lines, "coordinator's lease wait")
                cluster.control({"action": "pause", "node": 3})
                paused = True
                installing = wait(membership, lambda row: row["installation"]["state"] == "installing"
                                  and row["epoch"] == before["epoch"] + 1, "readable Installing", seconds=45)
                assert first.poll() is None and installing["boundary_slot"] == before["boundary_slot"]
                first.kill()
                assert first.wait(timeout=5) == -signal.SIGKILL
            finally:
                if first.poll() is None:
                    first.kill()
                if paused:
                    cluster.control({"action": "unpause", "node": 3})
        assert membership() == installing
        cluster.invoke(*args)
        after = membership()
        assert after["installation"]["state"] == "ready"
        assert (after["epoch"], after["members"]) == (installing["epoch"], installing["members"])
        assert after["boundary_slot"] >= installing["boundary_slot"]
        for member in after["members"]:
            origin = cluster.origins[cluster.node_ids.index(member["node_id"])]
            group = next(g for s in request(origin, "/topology")["stores"] if s["store_id"] == 0
                         for g in s["groups"] if g["group_id"] == 0)
            assert (group["membership_epoch"], group["membership_boundary_slot"],
                    group["local_replica_id"]) == (after["epoch"], installing["boundary_slot"], member["replica_id"])
        actual = cluster.api(witness_path)
        assert (actual["value_utf8"], actual["revision"]) == (witness["value_utf8"], witness["revision"])
        return after

    grown = interrupt_and_repeat("add", change("add", "--node", str(target)))
    [joined] = [m for m in grown["members"] if m["node_id"] == target]
    shrunk = interrupt_and_repeat("remove", change("remove", "--replica-id", str(joined["replica_id"])))
    assert len(shrunk["members"]) == 3 and all(m["node_id"] != target for m in shrunk["members"])
    assert not any(g["group_id"] == 0 for s in request(cluster.origins[3], "/topology")["stores"]
                   if s["store_id"] == 0 for g in s.get("groups", []))
    (cluster.artifacts / "group-zero-install.json").write_text(json.dumps(
        {"added": grown, "removed": shrunk, "witness_revision": witness["revision"]}, indent=2))
