# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Two normal Iceberg frontends over protected persistent catalog storage."""

import ipaddress
import json
import tomllib
import urllib.request

from access_startup import node_config, iceberg_credentials, private_text, write_credentials
from allocation import merged, toml_text
from allocation import node_data, start_node
from chunk_kv_fixture import ChunkKvCluster
from fixture import HTTP, wait


def access_config(file_grant_ttl_ms=None):
    """The configuration both frontends start with.

    A case that waits out a catalog's whole Clear grace names a short file grant
    lifetime; the others keep the server's own.
    """
    lifetime = "" if file_grant_ttl_ms is None else f"file_grant_ttl_ms = {file_grant_ttl_ms}\n"
    return (f"[iceberg]\nlarge_mirror_copies = 2\n{lifetime}\n"
            "[iceberg.small_write]\nconversion_enabled = false\nmirror_copies = 2\n")


class AccessIcebergCluster(ChunkKvCluster):
    def __init__(self, image, artifacts, bundle, native_files=False, catalog_lifecycle=False, gc_worker=False, gc_page_items=None, gc_interval_ms=100, gc_catalogs=(), deferred_access=False, file_grant_ttl_ms=None, gc_retry_base_ms=None, **kwargs):
        self.native_files = native_files
        self.catalog_lifecycle = catalog_lifecycle or gc_worker
        self.deferred_access = deferred_access
        self.gc_worker = gc_worker
        self.gc_page_items = gc_page_items
        self.gc_interval_ms = gc_interval_ms
        self.gc_catalogs = tuple(gc_catalogs)
        self.file_grant_ttl_ms = file_grant_ttl_ms
        self.gc_retry_base_ms = gc_retry_base_ms
        super().__init__(image, artifacts, bundle, **kwargs)

    def start(self):
        super().start()
        if not (self.native_files or self.catalog_lifecycle or self.deferred_access):
            self.client(self.bundle, "iceberg-initialize", "access_iceberg::initialize")
        settings = tomllib.loads(access_config(self.file_grant_ttl_ms))
        for index in (12, 13):
            address = str(ipaddress.ip_address(self.addresses[0]) + index)
            gc = {"enabled": bool((self.native_files and index == 13) or self.gc_worker)}
            if self.gc_worker:
                for key, value in (("catalogs", list(self.gc_catalogs)), ("interval_ms", self.gc_interval_ms),
                                   ("page_items", self.gc_page_items), ("retry_base_ms", self.gc_retry_base_ms)):
                    if value is not None:
                        gc[key] = value
            data = node_data(self, index)
            config = node_config(self, data, merged(settings, {"iceberg": {"listen": f"{address}:7502", "gc": gc},
                                                           "health": {"listen": "0.0.0.0:7501"}}), iceberg_credentials())
            if index == 12:
                # Host-side file tests use the same thresholds as the first frontend.
                (self.artifacts / "iceberg.toml").write_bytes((data / "access.toml").read_bytes())
            observed = start_node(self, index, data, ("server", "access", "iceberg", "--config", config, "serve"), address,
                running=not (self.native_files or self.catalog_lifecycle or self.deferred_access))
            if observed != address:
                raise AssertionError("Iceberg inspected IP differs from its listener address")
            self.addresses.append(observed)
            if not (self.native_files or self.catalog_lifecycle or self.deferred_access):
                self.ready_iceberg(index)
        if self.catalog_lifecycle:
            server_file = self.artifacts / "management.credentials"
            write_credentials(server_file, iceberg_credentials())
            for role in ("r", "w", "m", "c"):
                token = self.artifacts / f"command-{role}.token"
                private_text(token, role * 32)
                (self.artifacts / f"iceberg-{role}.toml").write_text(toml_text(merged(settings, {
                    "common": {"credentials_file": str(server_file), "management_seeds": self.origins[:3]},
                    "iceberg": {"command_token_file": str(token)},
                })))
            self.command("cp", self.servers[12] + ":/opt/crowdb/bin/crowdb-access-server",
                         str(self.artifacts / "release-access-cli"))
            self.command("cp", self.servers[12] + ":/opt/crowdb/lib",
                         str(self.artifacts / "release-cli-lib"))
        return self

    def ready_iceberg(self, index):
        address = self.addresses[index]
        def probe():
            state = json.loads(self.command("inspect", self.servers[index]))[0]["State"]
            if not state["Running"]:
                raise AssertionError("Iceberg exited: " + self.command("logs", self.servers[index]))
            path = "/_crowdb/metrics" if self.gc_worker else "/v1/config"
            token = "m" if self.gc_worker else "r"
            request = urllib.request.Request(f"http://{address}:7502{path}",
                headers={"Authorization": "Bearer " + token * 32})
            with HTTP.open(request, timeout=5) as response:
                return response.status == 200
        wait(probe, bool, "Iceberg authenticated catalog readiness")

    def control(self, body):
        result = super().control(body)
        if body.get("action") == "start":
            if body["node"] in (12, 13):
                self.ready_iceberg(body["node"])
            elif body["node"] == self.chunk_kv_index:
                self.ready_chunk_kv(recovering=True)
        return result
