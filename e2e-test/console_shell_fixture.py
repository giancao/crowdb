# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Host shell browser flows against the Web of a release node."""

from console_browser_client import BrowserClient
from console_node_web_fixture import NodeWebCluster


class ShellBrowserCluster(BrowserClient, NodeWebCluster):
    """One node, formed into a cluster unless the case asks for an earlier stage.

    With `spare`, a second node is admitted that holds no member of Group 0,
    so a flow can stop and start its KV service. The browser uses the Web of
    the first node, which admitted the second.
    """

    def __init__(self, image, artifacts, bundle, spare=False, stage="formed", **kwargs):
        super().__init__(image, artifacts, 1, console=spare, stage=stage, **kwargs)
        self.bundle = bundle
