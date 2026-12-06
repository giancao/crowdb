# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Scoped Docker stop, cleanup and ownership-aware image garbage collection."""

import json
import re
import stat

from docker_local_state import RECORDS, check_daemon, labels, load, record_path, require_owned
from host_cleanup import selected_records

IMAGE_SOURCE = "org.opencontainers.image.source"
CROWDB_SOURCE = "https://github.com/buzzcrow/crowdb"
LOCAL_IMAGE_TAG = re.compile(r"crowdb-[a-z0-9][a-z0-9._-]*:[\w.-]+", re.ASCII)


def selected(cluster, all_clusters, directory=RECORDS):
    if all_clusters:
        if directory.is_symlink():
            raise ValueError("cluster receipt directory must not be a symlink")
        return [load(path.stem, directory) for path in sorted(directory.glob("*.json"))]
    record = load(cluster, directory)
    if record is None:
        raise ValueError(f"cluster '{cluster}' has no local Docker ownership receipt; "
                         "use --all for recorded clusters or Docker tools for direct containers")
    return [record]


def current(docker, record, kind, identity):
    item = json.loads(docker.call(kind, "inspect", identity))[0]
    require_owned(item, record, kind)
    check_daemon(docker, record)
    return item


def stop(docker, record):
    check_daemon(docker, record)
    for item in docker.owned(record, "container"):
        item = current(docker, record, "container", item["Id"])
        if item["State"]["Running"]:
            docker.call("stop", "--time", "20", item["Id"])


def clean(docker, record, delete_data=False, directory=RECORDS, *, stop_running=True):
    binding = owned_binding(record, directory) if delete_data else None
    check_daemon(docker, record)
    if stop_running:
        stop(docker, record)
    elif any(item['State']['Running'] for item in docker.owned(record, 'container')):
        raise ValueError('cluster is running; refusing cleanup')
    for item in docker.owned(record, "container"):
        item = current(docker, record, "container", item["Id"])
        if item["State"]["Running"]:
            raise ValueError("container restarted during clean; retry after stopping its owner")
        docker.call("rm", item["Id"])
    for item in docker.owned(record, "network"):
        item = current(docker, record, "network", item["Id"])
        if item.get("Containers"):
            raise ValueError("owned bridge still has attached containers; refusing network deletion")
        docker.call("network", "rm", item["Id"])
    if delete_data:
        for item in docker.owned(record, "volume"):
            item = current(docker, record, "volume", item["Name"])
            if docker.call("ps", "-aq", "--filter", "volume=" + item["Name"]):
                raise ValueError("owned volume is referenced by another container")
            docker.call("volume", "rm", item["Name"])
        if binding:
            # Keep ownership retryable if removing the binding fails.
            binding.unlink()
        record_path(record["cluster"], directory).unlink()
    print(f"Cleaned containers and bridges for {record['cluster']}; "
          + ("deleted owned data volumes" if delete_data else "preserved data volumes and restart inputs"))


def owned_binding(record, directory):
    path = directory.parent / "clusters" / record["cluster"] / "target.json"
    if any(parent.is_symlink() for parent in (path, *path.parents)):
        raise ValueError("cluster target binding must not contain symlinks")
    if not path.exists():
        return None
    metadata = path.stat()
    if not stat.S_ISREG(metadata.st_mode) or metadata.st_mode & 0o077 or metadata.st_size > 32768:
        raise ValueError("cluster target binding must be a bounded private regular file")
    target = json.loads(path.read_text())
    expected = {"owner": record["owner"], "selection": {
        "runtime": "docker", "context": record["runtime"]["context"], "endpoint": record["runtime"]["endpoint"]}}
    if target.get("version") != 1 or target.get("name") != record["cluster"] or target.get("runtime") != expected:
        raise ValueError("cluster target binding differs from owned runtime inputs")
    return path


def image_garbage(docker, directory=RECORDS, runtime=None, *, include_tagged=False, dry_run=False):
    # Receipts keep their image even after the last container is cleaned.
    runtime = docker.identity() if runtime is None else runtime
    if docker.identity() != runtime:
        raise ValueError("Docker endpoint/context changed before image cleanup")
    retained = {record["image_id"] for record in selected(None, True, directory)}
    retained.update(record['image_id'] for record in selected_records(None, directory.parents[1]))
    filters = [] if include_tagged else ["--filter", "dangling=true"]
    candidates = docker.call("image", "ls", "-q", "--no-trunc", *filters, "--filter",
                             f"label={IMAGE_SOURCE}={CROWDB_SOURCE}").splitlines()
    for identity in dict.fromkeys(candidates):
        item = json.loads(docker.call("image", "inspect", identity))[0]
        if labels(item, "image").get(IMAGE_SOURCE) != CROWDB_SOURCE or item["Id"] in retained:
            continue
        tags = item.get("RepoTags") or []
        if tags and (not include_tagged or any(
                not LOCAL_IMAGE_TAG.fullmatch(tag) or tag.startswith("crowdb-node:") for tag in tags)):
            continue
        # Docker also reports repository digests for local archive imports.
        # Keep digest references outside the eligible repositories or pointing
        # to a manifest digest distinct from the local image config ID.
        local_digests = {tag.split(":", 1)[0] + "@" + item["Id"] for tag in tags}
        if set(item.get("RepoDigests") or []) - local_digests:
            continue
        # Docker requires tag removals when a single image has several tags.
        # Recheck each tag and all containers before the non-force removal.
        for reference in sorted(tags) or [item["Id"]]:
            if docker.identity() != runtime:
                raise ValueError("Docker endpoint/context changed during image cleanup")
            if docker.call("ps", "-aq", "--filter", "ancestor=" + item["Id"]):
                break
            if tags and json.loads(docker.call("image", "inspect", reference))[0]["Id"] != item["Id"]:
                raise ValueError(f"Docker tag {reference} changed during image cleanup")
            action = "Would remove" if dry_run else "Removing"
            print(f"{action} CROWDB Docker image: {reference}", flush=True)
            if not dry_run:
                docker.call("image", "rm", "--no-prune", reference)
