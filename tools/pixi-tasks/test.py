# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Host component tests and the dispatch of container E2E; product lifecycle belongs to E2E."""

import argparse
import json
import os
import re
import subprocess
import threading
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RUST_GROUPS = {
    "core": ("common", "test-harness", "protocol", "paxos-kv", "paxos-kv-client"),
    "storage": ("chunkdb-client", "chunk-kv", "chunk-kv-client", "chunk-kv-server",
                "chunk-stream", "paxos-kv-server", "diskdb", "diskdb-client", "chunkdb",
                "chunk-client", "diskio-client"),
    "access": ("access-multipart", "access-s3", "sdk-native", "sdk-native-python",
               "access-iceberg", "access-server", "access-dataset", "monitor"),
    "console": ("console-shared", "cli", "web"),
    "cpp-ffi": ("tree-ffi", "rpc-ffi", "rpc-test"),
}
DOMAINS = ("kv", "diskdb", "diskio", "chunkdb", "chunk-stream", "chunk-client",
           "chunk-kv", "s3", "iceberg", "dataset", "console", "deployment")
PROFILES = ("bridge-admission", "host", "containerd-host", "containerd-cluster",
            "ecosystem", "ecosystem-python")


def rust_test_command(group):
    command = ["cargo", "test", "--locked"]
    for package in RUST_GROUPS[group]:
        command += ["-p", f"crowdb-{package}"]
    if group == "access":
        command += ["--features", "crowdb-access-server/iceberg-e2e"]
    return command


def rust_test_environment(environment=None):
    environment = dict(os.environ if environment is None else environment)
    environment.setdefault("CARGO_PROFILE_DEV_DEBUG", "line-tables-only")
    environment.setdefault("CARGO_PROFILE_TEST_DEBUG", "line-tables-only")
    return environment


class Measurement:
    def __init__(self, group):
        self.directory = ROOT / ".crowdb-runtime/artifacts/unit" / f"{group}-{uuid.uuid4().hex}"
        self.directory.mkdir(parents=True)
        self.records = []

    def run(self, domain, command, cwd=ROOT, env=None):
        log = self.directory / f"{len(self.records):02d}-{domain}.log"
        started = time.monotonic()
        timeout_secs = int(os.environ.get("CROWDB_UNIT_STEP_TIMEOUT_SECS", "1800"))
        timed_out = threading.Event()
        print("+ " + " ".join(map(str, command)), flush=True)
        with log.open("w") as stream:
            with subprocess.Popen(command, cwd=cwd, env=env, text=True,
                                  stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as process:
                def abort_on_timeout():
                    timed_out.set()
                    message = f"\n[test.py] command timed out after {timeout_secs}s: {' '.join(map(str, command))}\n"
                    print(message, end="", flush=True)
                    stream.write(message)
                    stream.flush()
                    process.kill()

                timer = threading.Timer(timeout_secs, abort_on_timeout) if timeout_secs > 0 else None
                if timer is not None:
                    timer.daemon = True
                    timer.start()
                try:
                    for line in process.stdout:
                        stream.write(line)
                        print(line, end="", flush=True)
                    code = process.wait()
                finally:
                    if timer is not None:
                        timer.cancel()
        if timed_out.is_set() and code == 0:
            code = 124
        self.records.append(dict(domain=domain, command=command, exit_code=code,
                                 seconds=round(time.monotonic() - started, 3), log=str(log)))
        (self.directory / "results.json").write_text(json.dumps(self.records, indent=2) + "\n")
        print(f"Measurement: {self.directory / 'results.json'}", flush=True)
        if timed_out.is_set():
            raise subprocess.TimeoutExpired(command, timeout_secs)
        if code:
            raise subprocess.CalledProcessError(code, command)


def ctest_command(directory):
    command = ["ctest", "--test-dir", directory, "--output-on-failure", "--timeout", "120"]
    listing = json.loads(subprocess.check_output(
        ["ctest", "--test-dir", directory, "--show-only=json-v1"], cwd=ROOT, text=True))
    own, nested = set(), set()
    owner = (ROOT / directory).resolve()
    for test in listing["tests"]:
        arguments = test.get("command", [])
        if not arguments:
            # CTest registers a placeholder for an unbuilt GoogleTest binary in a nested project.
            properties = {item["name"]: item["value"] for item in test.get("properties", [])}
            if test["name"].endswith("_NOT_BUILT") and "WORKING_DIRECTORY" in properties:
                if owner in Path(properties["WORKING_DIRECTORY"]).resolve().parents:
                    nested.add(test["name"])
                    continue
            raise ValueError(f"CTest has no executable: {test['name']}")
        executable = next((arg.removeprefix("TEST_EXECUTABLE=") for arg in arguments
                           if arg.startswith("TEST_EXECUTABLE=")), arguments[0])
        parent = Path(executable).resolve().parent
        if not parent.is_relative_to(owner):
            raise ValueError(f"CTest executable has unknown ownership: {test['name']}")
        target = own if parent == owner else nested
        target.add(test["name"])
    if not own or own & nested:
        raise ValueError(f"CTest ownership is empty or ambiguous in {directory}")
    if nested:
        command += ["--exclude-regex", "^(" + "|".join(re.escape(name) for name in sorted(nested)) + ")$"]
    return command


def unit(group):
    environment = {"sdk": "iceberg-e2e", "boto3": "s3-e2e"}.get(group)
    if environment and os.environ.get("PIXI_ENVIRONMENT_NAME") != environment:
        subprocess.run(["pixi", "run", "-e", environment, "--", "python",
                        "tools/pixi-tasks/test.py", "unit", group], cwd=ROOT, check=True)
        return
    measurement = Measurement(group)
    if group == "cpp":
        for domain, directory in (("tree", "lib/crowdb-tree/build"),
                                  ("rpc", "lib/crowdb-rpc/build"),
                                  ("diskio", "app/crowdb-diskio/build")):
            measurement.run(domain, ctest_command(directory))
        measurement.run("common", ["lib/crowdb-tree/build/crowdb-common-build/crowdbcommon_tests"])
        measurement.run("cpp-ffi", rust_test_command("cpp-ffi") + ["--tests"], env=rust_test_environment())
    elif group == "cpp-tree":
        measurement.run("tree", ctest_command("lib/crowdb-tree/build"))
        measurement.run("common", ["lib/crowdb-tree/build/crowdb-common-build/crowdbcommon_tests"])
    elif group == "cpp-ffi":
        for domain, directory in (("rpc", "lib/crowdb-rpc/build"),
                                  ("diskio", "app/crowdb-diskio/build")):
            measurement.run(domain, ctest_command(directory))
    if group in RUST_GROUPS:
        measurement.run(group, rust_test_command(group) + ["--tests"], env=rust_test_environment())
    if group == "access":
        # Explicitly run the otherwise ignored SDK case with pinned dependencies.
        measurement.run("access", ["pixi", "run", "-e", "s3-e2e", "test-boto3-copy-error"])
    elif group == "boto3":
        env = rust_test_environment(dict(os.environ,
            CROWDB_S3_E2E_PYTHON=str(Path(os.environ["CONDA_PREFIX"]) / "bin/python")))
        measurement.run("access", ["pixi", "run", "-e", "default", "--", *rust_test_command("access"),
                                  "--test", "s3_copy_body_test",
                                  "official_boto3_recognizes_a_copy_error_after_http_200_and_keepalives",
                                  "--", "--ignored", "--exact"], env=env)
    elif group == "sdk":
        prefix = Path(os.environ["CONDA_PREFIX"])
        env = rust_test_environment(dict(os.environ,
            CROWDB_ICEBERG_E2E_PYTHON=str(prefix / "bin/python"),
            CROWDB_ICEBERG_E2E_MVN=str(prefix / "bin/mvn")))
        if not env.get("JAVA_HOME"):
            raise ValueError("run unit sdk in the iceberg-e2e environment")
        measurement.run("iceberg", ["mvn", "--batch-mode", "--no-transfer-progress", "-f",
                                   "e2e-test/clients/iceberg-java/pom.xml",
                                   "dependency:go-offline", "compile", "exec:help"], env=env)
        binaries = ['iceberg_namespace_sdk_test', 'iceberg_table_sdk_test',
                    'iceberg_commit_sdk_test', 'iceberg_java_response_loss_test']
        command = ["pixi", "run", "-e", "default", "--", *rust_test_command("access")]
        for binary in binaries:
            command += ['--test', binary]
        measurement.run("iceberg", command + ["--", "--ignored", "--test-threads=1"], env=env)
    elif group == "ui":
        for command in (["npm", "test"], ["npm", "run", "lint"]):
            measurement.run("console-ui", command, ROOT / "app/crowdb-web/ui")


def container_command(kind, selection, extra):
    memory = {"kv": 4096, "iceberg": 12288, "console": 16384, "all": 32768,
              "ecosystem": 10240, "ecosystem-python": 6144}.get(selection, 8192)
    command = ["pixi", "run", "-e", "default", "--", "python", "e2e-test/run.py",
               "--layer" if kind == "e2e" else "--profile", selection]
    for flag, variable, default in (
            ("--image", "CROWDB_E2E_IMAGE", "crowdb-node:dev"),
            ("--concurrency", "CROWDB_E2E_CONCURRENCY", "2" if kind == "e2e" else "1"),
            ("--node-cpus", "CROWDB_E2E_NODE_CPUS", "1"),
            ("--cpus", "CROWDB_E2E_CPUS", "4"),
            ("--memory-mib", "CROWDB_E2E_MEMORY_MIB", str(memory))):
        command += [flag, os.environ.get(variable, default)]
    if kind == "e2e" and selection in ("kv", "all"):
        command.append("--require-isolation")
    return command + extra


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    units = commands.add_parser("unit")
    units.add_argument("group", choices=(*RUST_GROUPS, "cpp", "cpp-tree", "ui", "sdk", "boto3"))
    for kind, choices in (("e2e", (*DOMAINS, "all")), ("profile", PROFILES)):
        sub = commands.add_parser(kind)
        sub.add_argument("selection", choices=choices)
    commands.add_parser("all")
    args, extra = parser.parse_known_args()
    if args.command in ("unit", "all") and extra:
        parser.error(f"unexpected arguments: {' '.join(extra)}")
    if args.command == "unit":
        unit(args.group)
    elif args.command == "all":
        for task in ("test-cpp", "test-core", "test-storage", "test-access",
                     "test-access-sdk", "test-console", "test-console-ui"):
            subprocess.run(["pixi", "run", task], cwd=ROOT, check=True)
        subprocess.run(["pixi", "run", "clean", "--runtime-only"], cwd=ROOT, check=True)
        subprocess.run(container_command("e2e", "all", []), cwd=ROOT, check=True)
    else:
        subprocess.run(container_command(args.command, args.selection, extra), cwd=ROOT, check=True)


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        raise SystemExit(error.returncode)
    except subprocess.TimeoutExpired:
        raise SystemExit(124)
