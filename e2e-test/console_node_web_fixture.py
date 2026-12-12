# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Web on admitted release nodes that run only KV."""

from contextlib import ExitStack
import ipaddress
import json
import tomllib
import urllib.error
import urllib.request
from urllib.parse import urlparse

from allocation import LABEL, create_network, node_data, start_node
from console_cli_io_fault import OwnedNetfilter
from console_native_policy import accept as accept_policy
from fixture import Cluster, HTTP, wait
from profiles.setup_choices import diskless_setup

LISTENERS = {"http_port": 7000, "rpc_port": 7001}
NODE_MEMORY_MIB = 768


class PeerPartition(OwnedNetfilter):
    """Drop TCP from the other voters while the host can still probe both sides."""

    def __init__(self, cluster, node):
        self.cluster = cluster
        self.node = node
        self._prepare_tools()
        with ExitStack() as cleanup:
            for peer in cluster.addresses[:cluster.voters]:
                if peer == cluster.addresses[node]:
                    continue
                for chain, direction in (("INPUT", "-s"), ("OUTPUT", "-d")):
                    rule = ("-p", "tcp", direction, str(ipaddress.ip_address(peer)), "-j", "DROP")
                    self.command("-I", chain, "1", *rule)
                    cleanup.callback(self.command, "-D", chain, *rule)
                    self.command("-C", chain, *rule)
            self.cleanup = cleanup.pop_all()

    def command(self, *args):
        name = self.cluster.servers[self.node]
        info = json.loads(self.cluster.command("inspect", name))[0]
        if (info["Config"]["Labels"].get(LABEL) != self.cluster.run_id or
                info["HostConfig"]["NetworkMode"] != self.cluster.run_id):
            raise ValueError("peer partition requires the fixture's owned bridge node")
        return self._run(info["Id"], *args)


class NodeWebCluster(Cluster):
    """The first `voters` nodes form Group 0; with `console`, one more node serves the console.

    Cases stop, freeze or damage voters. Their console is on a node that holds
    no member of the groups under test, so it answers throughout. A case that
    stops no node uses the Web of its only voter.

    `stage` says how far the fixture takes the nodes: `started` leaves them as
    they start, with no rack and no admission; `admitted` adds rack 1 and admits
    the voters to it; `formed` also forms Group 0. `web_config` is written as
    the Web's `config.json` before the first start, and the fixture then
    expects the node to refuse to run.
    """

    STAGES = ("started", "admitted", "formed")

    def __init__(self, image, artifacts, voters, console=True, stage="formed", web_config=None, **kwargs):
        if type(voters) is not int or not 1 <= voters <= 7:
            raise ValueError("node Web fixture needs one to seven voters")
        if type(console) is not bool or stage not in self.STAGES:
            raise ValueError("console node selection must be boolean and the stage a known one")
        if console and stage != "formed":
            raise ValueError("a console node joins a formed cluster")
        if web_config is not None and (type(web_config) is not str or stage != "started" or voters != 1):
            raise ValueError("a rejected Web config needs one node that is only started")
        super().__init__(image, artifacts, node_count=voters + console, wire_replicas=False,
                         advertise=True, **kwargs)
        self.voters = voters
        self.console = console
        self.stage = stage
        self.web_config = web_config
        self.node_ids = []

    def api(self, path, body=None, status=200, node=0):
        payload = None if body is None else json.dumps(body).encode()
        request = urllib.request.Request(f"http://{self.addresses[node]}:6135" + path,
            data=payload, headers={"Content-Type": "application/json"})
        try:
            with HTTP.open(request, timeout=20) as response:
                content = response.read().decode()
                if response.status != status:
                    raise AssertionError(f"{request.get_method()} {path}: {response.status}: {content}")
                return json.loads(content) if content else None
        except urllib.error.HTTPError as error:
            raise AssertionError(f"{request.get_method()} {path}: {error.code}: {error.read().decode()}") from error

    def start(self):
        subnet = create_network(self)
        host = json.loads(self.command("info", "--format", "{{json .}}"))["ID"]
        if not isinstance(host, str) or not host:
            raise AssertionError("Docker physical host identity is absent")
        for index in range(self.node_count):
            data = node_data(self, index, prepare_logs=False)
            environment, mounts = accept_policy(self, index, data, host, listeners=LISTENERS)
            # Each case names its Group 0 members; no node may form a cluster on its own.
            console = data / "console"
            console.mkdir(exist_ok=True)
            (console / "auto-join.json").write_text(json.dumps({"version": 1, "enabled": False}))
            if self.web_config is not None:
                (console / "config.json").write_text(self.web_config)
            name = f"{self.run_id}-prepare{index}"
            self.containers.append(name)
            self.command("run", "--rm", "--name", name, "--label", f"{LABEL}={self.run_id}",
                "--network", "none", "--user", "0", "--entrypoint", "/bin/chown",
                "--cpu-shares", "1024", "--env", "TOKIO_WORKER_THREADS=1", "--memory", "64m",
                "--mount", f"type=bind,source={data},target=/opt/crowdb/data", self.image,
                "-R", "crowdb:crowdb", "/opt/crowdb/data")
            self.containers.remove(name)
            self.addresses.append(start_node(self, index, data, (), memory=f"{NODE_MEMORY_MIB}m",
                pids_limit=512, address=str(subnet.network_address + index + 2), mounts=mounts,
                environment=(*environment, "CROWDB_DISK_INPUTS=[]"),
                preserve_network=self.preserve_network))
        if self.web_config is not None:
            return self.rejected()
        self.ready()
        for node in range(self.node_count):
            assert self.api("/api/node/auto-join", node=node)["enabled"] is False
        if self.stage != "started":
            self.form()
        self.origins = ([f"http://{address}:{LISTENERS['http_port']}" for address in self.addresses]
                        if self.stage == "formed" else [])
        (self.artifacts / "endpoints.json").write_text(json.dumps({
            "nodes": self.node_ids, "addresses": self.addresses, "console": self.addresses[-1],
            "ports": {"web": 6135, "kv": LISTENERS["http_port"], "kv_rpc": LISTENERS["rpc_port"]}}, indent=2))
        return self

    def rejected(self):
        state = wait(lambda: json.loads(self.command("inspect", self.servers[0]))[0]["State"],
                     lambda state: not state["Running"], "the node whose Web config is malformed", seconds=30)
        if state["ExitCode"] == 0:
            raise AssertionError("malformed Web config was accepted")
        (self.artifacts / "web-rejection.json").write_text(json.dumps({
            "state": state, "log": self.command("logs", self.servers[0])}, indent=2))
        return self

    def form(self):
        self.api("/api/racks", {"id": 1, "name": "rack"}, status=201)
        candidates = wait(lambda: self.api("/api/node/candidates"),
                          lambda result: len(result["candidates"]) == self.node_count,
                          "every node as a candidate", seconds=10)["candidates"]
        for index in range(self.voters):
            self.admit(candidates, index)
        if self.stage != "formed":
            return
        self.api("/api/cluster/init", {"nodes": self.node_ids}, status=202)
        wait(self.initialization, lambda phases: phases == ("active", "active"),
             "Group 0 on every voter", seconds=30)
        if self.console:
            self.admit(candidates, self.voters)
            wait(lambda: self.api("/api/node/status", node=self.voters)["phase"],
                 lambda phase: phase == "active", "the console node bound to the cluster", seconds=30)

    def ready(self):
        for address in self.addresses:
            wait(lambda: HTTP.open(f"http://{address}:6135/healthz", timeout=5).read(),
                 lambda body: body == b"ok", "node Web listener", seconds=20)

    def admit(self, candidates, index):
        candidate = next(entry for entry in candidates if any(
            urlparse(endpoint).hostname == self.addresses[index]
            for endpoint in entry["advertisement"]["monitor_endpoints"]))
        record = self.api("/api/node/admit", {
            "discovery_id": candidate["advertisement"]["discovery_id"], "rack_id": 1,
            "ssh_user": "crowdb", "ssh_port": 2222, "ssh_password": "crowdb",
            "setup": diskless_setup(LISTENERS)})
        if record["node_id"] != index + 1:
            raise AssertionError(f"node {index} was admitted as {record['node_id']}")
        self.node_ids.append(record["node_id"])

    def initialization(self):
        operation = self.api("/api/cluster/initialization")
        if operation["phase"] == "failed":
            raise AssertionError(f"monitor initialization failed: {operation}")
        return operation["phase"], self.api("/api/node/status")["phase"]

    def damage_journal(self, body):
        node, store, group = body.get("node"), body.get("store"), body.get("group")
        if any(type(value) is not int for value in (node, store, group)) or not 0 <= node < self.voters:
            raise ValueError("journal damage needs an owned voter, a store and a group")
        super().control({"action": "stop", "node": node})
        directory = f"kv/node-{self.node_ids[node]}/waldata/store{store}/group{group}"
        journal = self.data_paths[node] / directory
        segments = set(journal.glob("seg-*.ck"))
        target = max((path for path in segments if path.stat().st_size > 40), default=None)
        if target is None:
            raise AssertionError(f"no written WAL segment for store {store}, group {group} on node {node}")
        # Recovery seals the old segments before opening a new writer. A stopped
        # container can otherwise leave a crash tail whose truncation is valid.
        # Isolate the voter on a temporary internal network during the seal
        # restart so Group 0 cannot replicate new slots into the new segment and
        # move the accepted tip past `target`.
        container = self.servers[node]
        seal_net = f"{self.run_id}-seal-{node}"
        self.command("network", "create", "--internal", "--label", f"{LABEL}={self.run_id}", seal_net)
        disconnected = False
        connected_seal = False
        stopped = None
        try:
            self.command("network", "disconnect", self.run_id, container)
            disconnected = True
            self.command("network", "connect", seal_net, container)
            connected_seal = True
            super().control({"action": "start", "node": node})
            wait(lambda: set(journal.glob("seg-*.ck")) - segments, bool, "new WAL writer after replay")
            stopped = super().control({"action": "stop", "node": node})
            if stopped.get("ExitCode") != 0:
                raise AssertionError(f"seal-restart stop on node {node} did not exit cleanly: {stopped}")
        finally:
            if connected_seal:
                if stopped is None:
                    super().control({"action": "stop", "node": node})
                self.command("network", "disconnect", seal_net, container)
            if disconnected:
                self.command("network", "connect", "--ip", self.addresses[node], self.run_id, container)
            self.command("network", "rm", seal_net)
        # Damage one byte of the first record below the segment's seal length.
        script = ('open(my $f, "+<", $ARGV[0]) or die $!; binmode $f; seek($f, 40, 0) or die $!; '
                  'read($f, my $b, 1) == 1 or die "no record"; seek($f, 40, 0) or die $!; '
                  'print $f chr(ord($b) ^ 1); close $f or die $!; print $ARGV[0];')
        helper = f"{self.run_id}-journal-damage-{node}"
        self.containers.append(helper)
        segment = self.command(
            "run", "--rm", "--name", helper, "--label", f"{LABEL}={self.run_id}", "--network", "none",
            "--entrypoint", "/usr/bin/perl", "--cpu-shares", "1024", "--memory", "64m",
            "--mount", f"type=bind,source={self.data_paths[node]},target=/opt/crowdb/data", self.image,
            "-e", script, f"/opt/crowdb/data/{directory}/{target.name}")
        self.containers.remove(helper)
        super().control({"action": "start", "node": node})
        return {"segment": segment}

    def control(self, body):
        action = body.get("action")
        if action == "kv-read-timing":
            index = body["node"]
            if type(index) is not int or not 0 <= index < self.voters:
                raise ValueError("KV timing requires an owned voter")
            config = tomllib.loads(self.command("exec", self.servers[index], "cat", "/opt/crowdb/run/kv.toml"))
            return {key: config[key] for key in ("election_profile", "election", "server") if key in config}
        if action == "partition-voter":
            index = body.get("node")
            if type(index) is not int or not 0 <= index < self.voters or getattr(self, "partition", None):
                raise ValueError("peer partition requires one owned voter")
            self.partition = PeerPartition(self, index)
            return {"partitioned": index}
        if action == "rejoin-voter":
            if not getattr(self, "partition", None) or body.get("node") != self.partition.node:
                raise ValueError("voter has no matching peer partition")
            self.partition.cleanup.close()
            self.partition = None
            return {"rejoined": body["node"]}
        if action == "damage-journal":
            return self.damage_journal(body)
        if action not in ("stop-voters", "start-voters", "kill-voters"):
            return super().control(body)
        if type(body.get("node")) is not int or body["node"] != 0:
            raise ValueError("voter-group action requires its owned first node")
        for index in range(self.voters):
            super().control({"action": "status", "node": index})
        names = self.servers[:self.voters]
        commands = {"stop-voters": ("stop", "--time", "10"), "start-voters": ("start",),
                    "kill-voters": ("kill", "--signal", "KILL")}
        self.command(*commands[action], *names)
        if action == "kill-voters":
            for index in range(self.voters):
                state = super().control({"action": "status", "node": index})
                assert not state["Running"] and state["ExitCode"] == 137, state
        return {"nodes": self.voters}
