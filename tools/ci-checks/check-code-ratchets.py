#!/usr/bin/env python3
# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.

"""Keep the counted exceptions to the coding rules from growing.

Each ratchet counts matching lines per file. A count may fall, never rise: an
addition is a decision, recorded by raising the entry in code-ratchets.json in
the same reviewed change.

  (default)  compare the working tree with the baseline
  --update   lower baseline entries that both the working tree and the index
             have dropped below
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
BASELINE = ROOT / "tools/ci-checks/code-ratchets.json"

RUST = re.compile(r"^(?:app|lib|container|e2e-test|tools)/.+\.rs$")
RUST_PRODUCTION = re.compile(r"^(?:app|lib|container)/(?:[^/]+/)+src/.+\.rs$")
CPP = re.compile(r"^(?:lib/crowdb-(?:tree|common|rpc|protocol)|app/crowdb-diskio)/.+\.(?:cpp|h)$")
CPP_PRODUCTION = re.compile(
    r"^(?:lib/crowdb-tree/(?:src|include)|lib/crowdb-common/cpp|lib/crowdb-rpc/(?:src|include)"
    r"|lib/crowdb-protocol/cpp|app/crowdb-diskio/src)/.+\.(?:cpp|h)$"
)
NON_PRODUCTION = re.compile(r"/(?:tests|benches|bench|examples)/")


@dataclass(frozen=True)
class Ratchet:
    name: str
    rule: str
    scope: re.Pattern[str]
    production_only: bool
    pattern: re.Pattern[str] | None = None
    # A ratchet without a pattern counts files longer than this many lines.
    max_lines: int = 0

    def covers(self, path: str) -> bool:
        if not self.scope.match(path):
            return False
        return not (self.production_only and NON_PRODUCTION.search(path))

    def count(self, lines: list[str]) -> int:
        if self.pattern is None:
            return int(len(lines) > self.max_lines)
        return sum(1 for line in lines if self.pattern.search(line))


RATCHETS = [
    Ratchet(
        "sync-primitive",
        "Locks and wait/notify primitives are design decisions; agree on the exception first.",
        RUST_PRODUCTION,
        True,
        re.compile(r"\b(?:Mutex|RwLock|Condvar|Semaphore|Notify|Barrier)::(?:new|const_new|default|from)\("),
    ),
    Ratchet(
        "blocking-bridge",
        "Task flows resume through completion instead of blocking or borrowing a thread.",
        RUST_PRODUCTION,
        True,
        re.compile(r"\b(?:block_on|spawn_blocking|block_in_place)\(|\bthread::sleep\("),
    ),
    Ratchet(
        "cpp-blocking-primitive",
        "Locks, condition variables and sleeps are design decisions; agree on the exception first.",
        CPP_PRODUCTION,
        True,
        # Count the primitive wherever its type is named, including inside a
        # container or smart pointer, but not as the argument of a lock holder.
        re.compile(
            r"(?<!lock_guard<)(?<!unique_lock<)(?<!scoped_lock<)(?<!shared_lock<)"
            r"\bstd::(?:mutex|shared_mutex|recursive_mutex|timed_mutex|condition_variable(?:_any)?"
            r"|counting_semaphore|binary_semaphore|latch|barrier)\b"
            r"|\bstd::this_thread::sleep_(?:for|until)\b|\bsync_wait\b"
        ),
    ),
    Ratchet(
        "unsafe-allowance",
        "Unsafe code stays inside the existing FFI and low-level boundaries.",
        RUST,
        False,
        re.compile(r"allow\([^)]*\bunsafe_code\b"),
    ),
    Ratchet(
        "inline-test",
        "Tests and their helpers live under the crate's tests/ directory.",
        RUST_PRODUCTION,
        True,
        re.compile(r"#\[cfg\(test\)\]"),
    ),
    Ratchet(
        "trace-log",
        "Production code does not keep trace-level logging.",
        RUST_PRODUCTION,
        True,
        re.compile(r"\btrace!\("),
    ),
    Ratchet(
        "dead-code-allowance",
        "Delete unused production code instead of silencing the warning.",
        RUST_PRODUCTION,
        True,
        re.compile(r"allow\([^)]*\bdead_code\b"),
    ),
    Ratchet(
        "long-function-allowance",
        "Split a function that exceeds the lint limit instead of exempting it.",
        RUST,
        False,
        re.compile(r"allow\([^)]*clippy::too_many_lines"),
    ),
    Ratchet(
        "cpp-nolint",
        "Disable a check in .clang-tidy with a reason instead of suppressing single lines.",
        CPP,
        False,
        re.compile(r"NOLINT"),
    ),
    Ratchet(
        "large-rust-file",
        "Split a Rust source file before it grows past 1000 lines.",
        RUST,
        False,
        max_lines=1000,
    ),
]

Counts = dict[str, dict[str, int]]


# These crates hold the FFI boundary and do not inherit the workspace lints,
# which deny unsafe code. Every other member must inherit them.
LINT_EXEMPT_MEMBERS = {"lib/crowdb-tree/ffi", "lib/crowdb-rpc/ffi"}


def source_files() -> list[str]:
    """List tracked files and new files that are not ignored yet."""
    result = subprocess.run(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    return sorted({path for path in result.stdout.split("\0") if path})


def lint_inheritance_errors() -> list[str]:
    with (ROOT / "Cargo.toml").open("rb") as source:
        members = tomllib.load(source)["workspace"]["members"]
    errors = []
    for member in members:
        with (ROOT / member / "Cargo.toml").open("rb") as source:
            inherits = tomllib.load(source).get("lints", {}).get("workspace") is True
        if not inherits and member not in LINT_EXEMPT_MEMBERS:
            errors.append(f"{member}/Cargo.toml: add `[lints] workspace = true`")
        if inherits and member in LINT_EXEMPT_MEMBERS:
            errors.append(f"{member} inherits the workspace lints; remove it from LINT_EXEMPT_MEMBERS")
    return errors


def count_text(path: str, text: str, counts: Counts) -> None:
    lines = text.splitlines()
    for ratchet in RATCHETS:
        if ratchet.covers(path):
            count = ratchet.count(lines)
            if count:
                counts[ratchet.name][path] = count


def current_counts() -> Counts:
    counts: Counts = {ratchet.name: {} for ratchet in RATCHETS}
    for path in source_files():
        if not any(ratchet.covers(path) for ratchet in RATCHETS):
            continue
        try:
            text = (ROOT / path).read_text(encoding="utf-8", errors="replace")
        except (FileNotFoundError, IsADirectoryError):
            continue
        count_text(path, text, counts)
    return counts


def staged_counts(paths: set[str]) -> Counts:
    """Count the index content, which a partial commit publishes."""
    counts: Counts = {ratchet.name: {} for ratchet in RATCHETS}
    for path in sorted(paths):
        result = subprocess.run(
            ["git", "show", f":{path}"], cwd=ROOT, capture_output=True, text=True, errors="replace"
        )
        if result.returncode == 0:
            count_text(path, result.stdout, counts)
    return counts


def write_baseline(counts: Counts) -> None:
    ordered = {
        ratchet.name: dict(sorted(counts.get(ratchet.name, {}).items())) for ratchet in RATCHETS
    }
    BASELINE.write_text(json.dumps(ordered, indent=2) + "\n", encoding="utf-8")


def main() -> int:
    arguments = sys.argv[1:]
    if arguments not in ([], ["--update"]):
        print(__doc__, file=sys.stderr)
        return 2
    update = bool(arguments)
    inheritance = lint_inheritance_errors()
    if inheritance:
        print("workspace lint inheritance failed:", file=sys.stderr)
        for error in inheritance:
            print(f"  {error}", file=sys.stderr)
        return 1
    counts = current_counts()
    if not BASELINE.exists():
        if not update:
            print(f"missing baseline: {BASELINE.relative_to(ROOT)}", file=sys.stderr)
            return 1
        write_baseline(counts)
        print("code ratchets: baseline created")
        return 0
    baseline: Counts = json.loads(BASELINE.read_text(encoding="utf-8"))
    unknown = sorted(set(baseline) - {ratchet.name for ratchet in RATCHETS})
    if unknown:
        print(f"baseline names unknown ratchets: {', '.join(unknown)}", file=sys.stderr)
        return 1
    if update:
        staged = staged_counts({path for files in baseline.values() for path in files})
        for name, files in baseline.items():
            lowered = {
                path: min(limit, max(counts[name].get(path, 0), staged[name].get(path, 0)))
                for path, limit in files.items()
            }
            baseline[name] = {path: limit for path, limit in lowered.items() if limit}
        write_baseline(baseline)

    failed = False
    slack = 0
    for ratchet in RATCHETS:
        limits = baseline.get(ratchet.name, {})
        found = counts[ratchet.name]
        risen = [
            (path, count, limits.get(path, 0))
            for path, count in sorted(found.items())
            if count > limits.get(path, 0)
        ]
        slack += sum(limit - found.get(path, 0) for path, limit in limits.items())
        if not risen:
            continue
        if not failed:
            print("code ratchets exceeded:", file=sys.stderr)
            failed = True
        print(f"  {ratchet.name}: {ratchet.rule}", file=sys.stderr)
        for path, count, limit in risen:
            print(f"    {path}: {count}, baseline {limit}", file=sys.stderr)
    if failed:
        print(
            f"An agreed addition raises its entry in {BASELINE.relative_to(ROOT)} in the same change.",
            file=sys.stderr,
        )
        return 1

    print(f"code ratchets: {len(RATCHETS)} ratchets hold")
    for ratchet in RATCHETS:
        found = counts[ratchet.name]
        print(f"  {ratchet.name}: {sum(found.values())} in {len(found)} files")
    if slack:
        print(f"  {slack} baselined entries are gone; --update lowers the baseline once they are committed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
