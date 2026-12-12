# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Check release startup boundaries using the same immutable server image."""

import json
import subprocess
import time
import uuid
from pathlib import Path

from access_startup import iceberg_credentials, write_credentials
from allocation import toml_text
from fixture import LABEL, docker


# A complete topology of one node. A node profile has no tables for it, so it fails the decode.
PRESET_TOPOLOGY = """
[[nodes]]
node_id = 1
rack_id = 1

[[groups]]
store_id = 0
group_id = 0
replica_id = 1
node_id = 1
rpc_endpoint = "127.0.0.1:11135"
role = "system"

[[groups]]
store_id = 0
group_id = 1
replica_id = 2
node_id = 1
rpc_endpoint = "127.0.0.1:11135"
role = "data"

[[disks]]
disk_id = "00000000000000010000000000000001"
disk_group_id = 101
node_id = 1
path = "/opt/crowdb/data/disks/disk-0001.img"
capacity_bytes = 17179869184
zone_size_bytes = 17179869184

[[disks]]
disk_id = "00000000000000010000000000000002"
disk_group_id = 101
node_id = 1
path = "/opt/crowdb/data/disks/disk-0002.img"
capacity_bytes = 17179869184
zone_size_bytes = 17179869184

[[disks]]
disk_id = "00000000000000010000000000000003"
disk_group_id = 101
node_id = 1
path = "/opt/crowdb/data/disks/disk-0003.img"
capacity_bytes = 17179869184
zone_size_bytes = 17179869184

[[disks]]
disk_id = "00000000000000010000000000000004"
disk_group_id = 101
node_id = 1
path = "/opt/crowdb/data/disks/disk-0004.img"
capacity_bytes = 17179869184
zone_size_bytes = 17179869184
"""

def check_startup(image, artifacts):
    root = Path(artifacts) / "release-startup"
    root.mkdir()
    results = []

    def check(case, arguments, expected, mounts=(), environment=(), entrypoint=None):
        name = "crowdb-e2e-startup-" + uuid.uuid4().hex
        data = root / case
        data.mkdir()
        if case == "managed-root":
            (data / "accepted-node.json").write_text("{}")
        command = ["docker", "run", "--name", name, "--label", f"{LABEL}={name}",
                   "--network", "none", "--cpu-shares", "1024", "--env", "TOKIO_WORKER_THREADS=1", "--memory", "512m",
                   "--pids-limit", "256", "--mount",
                   f"type=bind,source={data.resolve()},target=/opt/crowdb/data"]
        for mount in mounts:
            command.extend(["--mount", mount])
        for value in environment:
            command.extend(["--env", value])
        if entrypoint is not None:
            command.extend(["--entrypoint", entrypoint])
        started = time.monotonic()
        try:
            result = subprocess.run(command + [image, *arguments], capture_output=True,
                                    text=True, timeout=30, check=False)
            (root / f"{case}.log").write_text(result.stdout + result.stderr)
            assert result.returncode != 0, f"{case}: invalid startup succeeded"
            diagnostic = result.stdout + result.stderr
            accepted = (expected,) if isinstance(expected, str) else expected
            assert any(text in diagnostic for text in accepted), f"{case}: {diagnostic}"
            results.append({"case": case, "seconds": time.monotonic() - started,
                            "exit_code": result.returncode, "status": "pass"})
        finally:
            # Never remove a resource that a different owner replaced.
            labels = json.loads(docker("inspect", "--format", "{{json .Config.Labels}}", name))
            if labels.get(LABEL) != name:
                raise AssertionError(f"startup container ownership changed: {name}")
            docker("rm", "-f", name)

    check("unknown-service", ["server", "unknown"], "Unknown server service")
    check("iceberg-missing-credentials", ["iceberg"], "common.credentials_file is required",
          environment=("CROWDB_MANAGEMENT_SEEDS=127.0.0.1:1",),
          entrypoint="/opt/crowdb/bin/crowdb-access-server")
    for case, writer in (("missing", None), ("short", "short"),
                         ("reader", "r" * 32), ("manager", "m" * 32), ("clearer", "c" * 32)):
        values = iceberg_credentials()
        if writer is None:
            del values["CROWDB_ICEBERG_WRITE_TOKEN"]
        else:
            values["CROWDB_ICEBERG_WRITE_TOKEN"] = writer
        private = root / f"writer-{case}.credentials"
        write_credentials(private, values)
        config = root / f"writer-{case}.toml"
        config.write_text(toml_text({"common": {"credentials_file": "/credentials", "management_seeds": ["127.0.0.1:1"]}}))
        expected = ("missing credential CROWDB_ICEBERG_WRITE_TOKEN" if writer is None else "invalid or oversized text field")
        check("iceberg-writer-" + case, ["iceberg", "--config", "/access.toml", "serve"], expected,
              mounts=(f"type=bind,source={private.resolve()},target=/credentials,readonly",
                      f"type=bind,source={config.resolve()},target=/access.toml,readonly"),
              entrypoint="/opt/crowdb/bin/crowdb-access-server")
    check("chunk-kv-missing-config", ["server", "chunk-kv", "--config", "/opt/crowdb/etc/missing.toml",
          "--log-dir", "/opt/crowdb/data/log/chunk-kv", "--log"], "failed to load configuration")
    check("managed-root", ["server", "paxos-kv"], "requires a separate data root")
    check("web-without-configuration", ["server", "web"], "--config")
    profile = root / "invalid-profile.toml"
    profile.write_text("version = [\n")
    check("invalid-profile", [], "failed to decode deployment profile", mounts=(
        f"type=bind,source={profile.resolve()},target=/opt/crowdb/etc/selected.toml,readonly",),
        environment=("CROWDB_PROFILE_PATH=/opt/crowdb/etc/selected.toml",))
    repository = Path(__file__).resolve().parents[1]
    source = (repository / "container/oci-image/node-profile.toml").read_text()
    catalog_error = "node profile requires the complete service catalog"
    for case, body, expected in (
            ("unknown-selected-service", source.replace('[[services]]\nid = "web"',
                '[[services]]\nid = "unknown"', 1), catalog_error),
            ("missing-selected-dependency", source.replace('dependencies = ["kv"]',
                'dependencies = ["missing"]', 1), "service diskdb has an invalid dependency"),
            ("preset-selected-topology", source + PRESET_TOPOLOGY, "failed to decode deployment profile")):
        profile = root / f"{case}.toml"
        profile.write_text(body)
        check(case, [], expected, mounts=(
            f"type=bind,source={profile.resolve()},target=/opt/crowdb/etc/selected.toml,readonly",),
            environment=("CROWDB_PROFILE_PATH=/opt/crowdb/etc/selected.toml",))
        for path in ("node-identity", "ssh", "bootstrap", "kv"):
            if (root / case / path).exists():
                raise AssertionError(f"{case}: invalid selection created {path}")
    (root / "timing.json").write_text(json.dumps(results, indent=2))
