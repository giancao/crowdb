# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Shared owned network, node mounts and release-container allocation."""

import ipaddress
import json
import shutil
import tomllib
import uuid
from pathlib import Path

LABEL = "org.crowdb.e2e.run"
# Where a node monitor looks for the override of each service kind. The
# tests provide theirs to every node container they start.
OVERRIDES = Path(__file__).resolve().parent / "overrides"
OVERRIDES_TARGET = "/opt/crowdb/etc/overrides"


def merged(base, extra):
    """`extra` laid over `base`, table by table."""
    result = dict(base)
    for key, value in extra.items():
        both = isinstance(value, dict) and isinstance(result.get(key), dict)
        result[key] = merged(result[key], value) if both else value
    return result


def toml_text(table, path=()):
    """A table of scalars, arrays of scalars and tables, written as TOML."""
    lines = []
    for key, value in table.items():
        if isinstance(value, dict):
            continue
        if isinstance(value, list) and any(isinstance(item, (dict, list)) for item in value):
            raise ValueError(f"override key {'.'.join((*path, key))} holds a nested array")
        lines.append(f"{key} = {json.dumps(value)}")
    if path and lines:
        lines.insert(0, "[" + ".".join(path) + "]")
    for key, value in table.items():
        if isinstance(value, dict):
            lines.append(toml_text(value, (*path, key)).rstrip("\n"))
    return "\n".join(line for line in lines if line) + "\n"


def overrides(cluster):
    """The directory of override files the nodes of `cluster` carry.

    Every node takes the test timing of `OVERRIDES`. What a case names for a
    kind of service is laid over the file of that kind, so the case states
    only where it differs from the other cases. A kind a case maps to `None`
    carries no file: the case is about the defaults of the product.
    """
    extra = getattr(cluster, "service_overrides", ())
    if not extra:
        return OVERRIDES
    directory = cluster.artifacts / "overrides"
    if not directory.exists():
        shutil.copytree(OVERRIDES, directory)
        for kind, text in extra:
            path = directory / f"{kind}.toml"
            if text is None:
                path.unlink(missing_ok=True)
                continue
            shared = tomllib.loads(path.read_text()) if path.exists() else {}
            path.write_text(toml_text(merged(shared, tomllib.loads(text))))
    return directory


def create_network(cluster):
    if getattr(cluster, "host_network", False):
        from native_s3_hca import loopback_subnet
        return loopback_subnet(cluster)
    # Record before allocation because a timed-out request may have succeeded.
    cluster.network_created = True
    create = ("network", "create", "--label", f"{LABEL}={cluster.run_id}")
    if not cluster.advertise:
        cluster.command(*create, cluster.run_id)
        return None
    # A subnet is two bytes of the run id, so two fixtures that run at once
    # can draw the same one. The daemon refuses the second; it takes the next
    # two bytes instead.
    identity = uuid.UUID(cluster.run_id.removeprefix("crowdb-e2e-")).bytes
    for first in range(0, len(identity), 2):
        subnet = ipaddress.ip_network(f"10.{identity[first]}.{identity[first + 1]}.0/24")
        if subnet.num_addresses < cluster.node_count + 3:
            raise ValueError("fixture network cannot fit the advertised nodes")
        try:
            cluster.command(*create, "--subnet", str(subnet), cluster.run_id)
            return subnet
        except RuntimeError as error:
            if "Pool overlaps" not in str(error) or first + 2 == len(identity):
                raise
    raise AssertionError("unreachable")


def node_data(cluster, index, prepare_logs=True):
    data = (cluster.data_root / f"node{index}" / "data").resolve()
    data.mkdir(parents=True)
    # Move the reserved media into this fresh mount without changing device or inode.
    media = data.parent / "media"
    if media.exists():
        media.rename(data / "media")
    if prepare_logs:
        (data / "log").mkdir()
        (data / "log" / "container.log").touch()
    cluster.data_paths.append(data)
    (cluster.artifacts / "mounts.json").write_text(json.dumps({
        "container_data": "/opt/crowdb/data",
        "host_data": [str(path) for path in cluster.data_paths]}, indent=2))
    return data


def start_node(cluster, index, data, arguments, address=None, environment=(), mounts=(),
               memory="512m", running=True, preserve_network=False,
               network_container=None, pids_limit=256):
    if type(pids_limit) is not int or not 1 <= pids_limit <= 4096:
        raise ValueError("node PID limit must be a bounded positive count")
    if not running and address is None:
        raise ValueError("a deferred node needs an explicit advertised address")
    if getattr(cluster, "host_network", False):
        if not running or preserve_network or network_container is not None:
            raise ValueError("HCA host profile requires directly running owned nodes")
        from native_s3_hca import start_host_node
        return start_host_node(cluster, index, data, arguments, address, environment, mounts,
                               memory, pids_limit)
    name = f"{cluster.run_id}-node{index}"
    network_owner = None
    if network_container is not None:
        if preserve_network or not running or address is None or network_container not in cluster.servers:
            raise ValueError("shared namespace requires one existing owned server and an address")
        owner = json.loads(cluster.command("inspect", network_container))[0]
        if (owner["Config"]["Labels"].get(LABEL) != cluster.run_id or owner["Image"] != cluster.image
                or owner["NetworkSettings"]["Networks"].get(cluster.run_id, {}).get("IPAddress") != address):
            raise ValueError("shared namespace ownership, image or address changed")
        network_owner = network_container
    if preserve_network:
        if address is None or not running:
            raise ValueError("a retained network needs a running node with an explicit address")
        network_owner = name + "-network"
        cluster.containers.append(network_owner)
        cluster.command("run", "-d", "--name", network_owner, "--label", f"{LABEL}={cluster.run_id}",
                        "--network", cluster.run_id, "--ip", address, "--cpu-shares", "1024", "--env", "TOKIO_WORKER_THREADS=1",
                        "--memory", "16m", "--pids-limit", "8", "--entrypoint", "/bin/sleep",
                        cluster.image, "infinity")
        owner = json.loads(cluster.command("inspect", network_owner))[0]
        if owner["NetworkSettings"]["Networks"][cluster.run_id]["IPAddress"] != address:
            raise AssertionError("retained network lost its explicit address")
    # A timed-out allocation can already exist; record it before contacting Docker.
    cluster.containers.append(name)
    cluster.servers.append(name)
    network_args = (("--network", f"container:{network_owner}") if network_owner else
                    ("--network", cluster.run_id, "--network-alias", f"node{index}",
                     *(("--ip", address) if address else ())))
    environment_args = tuple(item for value in environment for item in ("--env", value))
    mounts = (*mounts, f"type=bind,source={overrides(cluster)},target={OVERRIDES_TARGET},readonly")
    mount_args = tuple(item for value in mounts for item in ("--mount", value))
    data_mount = ("--mount", f"type=bind,source={data},target=/opt/crowdb/data") if data is not None else ()
    cpu_shares = str(round(float(getattr(cluster, "node_cpus", 1)) * 1024))
    security_options = tuple(getattr(cluster, "security_options", ()))
    security_args = tuple(item for value in security_options for item in ("--security-opt", value))
    operation = ("run", "-d") if running else ("create",)
    cluster.command(*operation, "--name", name, "--label", f"{LABEL}={cluster.run_id}",
                    *network_args, "--cpu-shares", cpu_shares, "--env", "TOKIO_WORKER_THREADS=1", "--memory", memory, "--pids-limit", str(pids_limit),
                    *security_args, *data_mount,
                    *mount_args, *environment_args, "--ulimit", "core=-1", cluster.image, *arguments)
    info = json.loads(cluster.command("inspect", name))[0]
    if network_owner:
        if info["HostConfig"]["NetworkMode"] not in (f"container:{network_owner}", f"container:{owner['Id']}"):
            raise AssertionError("server lost its retained network namespace")
        return address
    network = info["NetworkSettings"]["Networks"][cluster.run_id]
    if not running:
        if network.get("IPAMConfig", {}).get("IPv4Address") != address:
            raise AssertionError("deferred node lost its explicit network address")
        return address
    return network["IPAddress"]


def observed_address(cluster, info, expected):
    if getattr(cluster, "host_network", False):
        if info["HostConfig"]["NetworkMode"] != "host" or info["Config"]["Labels"].get(LABEL) != cluster.run_id:
            raise ValueError("HCA node lost its owned host network")
        return expected
    return info["NetworkSettings"]["Networks"][cluster.run_id]["IPAddress"]
