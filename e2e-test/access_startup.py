# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Build Access startup files for an isolated node or host management command."""

import os

from allocation import merged, toml_text


def private_text(path, text):
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(fd, "w") as stream:
        stream.write(text)


def write_credentials(path, credentials):
    private_text(path, "".join(f"{name}={value}\n" for name, value in credentials.items()))


def iceberg_credentials():
    return {f"CROWDB_ICEBERG_{role}_TOKEN": char * 32 for role, char in
            (("READ", "r"), ("WRITE", "w"), ("MANAGE", "m"), ("CLEAR", "c"))}


def node_config(cluster, data, settings, credentials):
    secrets = data / "access.credentials"
    write_credentials(secrets, credentials)
    cluster.command("run", "--rm", "--network", "none", "--entrypoint", "chown",
                    "--mount", f"type=bind,source={secrets},target=/credential",
                    cluster.image, "crowdb:crowdb", "/credential")
    common = {"common": {"credentials_file": "/opt/crowdb/data/access.credentials",
                         "log_dir": "/opt/crowdb/data/log/access", "management_seeds": cluster.origins[:3]}}
    (data / "access.toml").write_text(toml_text(merged(common, settings)))
    return "/opt/crowdb/data/access.toml"
