# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Host shell browser flows against the Web of a release node."""

from console_browser_client import BrowserClient
from control import Control
from fixture import wait
from console_node_web_fixture import NodeWebCluster


class ShellBrowserCluster(BrowserClient, NodeWebCluster):
    """The browser uses the first node's Web. Form Group 0 with the requested
    voters and optionally admit a spare without a Group 0 replica.
    """

    def __init__(self, image, artifacts, bundle, voters=1, spare=False, stage="formed", **kwargs):
        super().__init__(image, artifacts, voters, console=spare, stage=stage, **kwargs)
        self.bundle = bundle

    def recovery_browser(self, name):
        group = "/api/stores/7/groups/70"
        self.api("/api/stores", {"store_id": 7, "nodes": [1, 2, 3]}, status=201)
        self.api("/api/stores/7/groups", {"group_id": 70, "replica_id": 1, "nodes": [1, 2, 3]}, status=201)
        wait(lambda: self.api(group), lambda g: g["state"] == "healthy" and len(g["replicas"]) == 3,
             "three voting replicas ready")
        for value in ("one", "two", "chosen"):
            result = self.api(group + "/kv/put", {"key": "witness", "value": value})
            assert result["ok"], result
        self.damage_journal({"node": 2, "store": 7, "group": 70})
        wait(lambda: self.api(group), lambda g: any(r["state"] == "damaged" and r["replica_id"] == 3
             for r in g["replicas"]), "the restarted node reports its damaged replica")
        with Control(self) as control:
            self.browser(name, extra_env={"CROWDB_E2E_CONTROL": str(control.directory)})
