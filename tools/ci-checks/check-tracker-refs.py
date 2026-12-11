#!/usr/bin/env python3
# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.

"""Reject tracker and planning identifiers in repository content.

Comments, documentation and commit messages describe behavior in their own
words. A requirement number or a planning-document reference means nothing to
a reader who only has this repository.

  (default)       count matching lines in every tracked file and compare them
                  with the per-file baseline; a count may fall, never rise
  --staged        check only the lines added by the staged change
  --message FILE  check a commit message
  --update        lower baseline entries that both the working tree and the
                  index have dropped below

The staged and message modes also apply the patterns listed, one regular
expression per line, in the untracked file `<git dir>/info/tracker-ref-patterns`.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
BASELINE = ROOT / "tools/ci-checks/tracker-refs-baseline.json"
SELF = Path(__file__).resolve().relative_to(ROOT).as_posix()

# One-digit numbers are left out: they collide with type parameters.
PATTERNS: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"\bR[0-9]{2,3}\b"), "requirement number"),
    (re.compile(r"\bplan-[a-z][a-z-]*\s+#[0-9]+"), "plan item"),
    (re.compile(r"\bdoc/" r"backlog\b"), "planning document"),
]
EXCLUDED_PREFIXES = ("third-party/",)
EXCLUDED_SUFFIXES = (".lock", "package-lock.json", ".svg")
EXCLUDED_FILES = {SELF, BASELINE.relative_to(ROOT).as_posix()}


def git(*arguments: str) -> str:
    result = subprocess.run(
        ["git", *arguments], cwd=ROOT, check=True, capture_output=True, text=True, errors="replace"
    )
    return result.stdout


def local_patterns() -> list[tuple[re.Pattern[str], str]]:
    """Read additional patterns kept outside version control, one per line."""
    common = Path(git("rev-parse", "--git-common-dir").strip())
    path = (common if common.is_absolute() else ROOT / common) / "info/tracker-ref-patterns"
    if not path.is_file():
        return []
    patterns = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            patterns.append((re.compile(line), "local pattern"))
    return patterns


def included(path: str) -> bool:
    return not (
        path in EXCLUDED_FILES
        or path.startswith(EXCLUDED_PREFIXES)
        or path.endswith(EXCLUDED_SUFFIXES)
    )


def match(line: str, patterns: list[tuple[re.Pattern[str], str]]) -> str | None:
    for pattern, kind in patterns:
        if pattern.search(line):
            return kind
    return None


def count_lines(text: str) -> int:
    return sum(1 for line in text.splitlines() if match(line, PATTERNS))


def current_counts() -> dict[str, int]:
    counts: dict[str, int] = {}
    # New files that are not ignored yet count too, so they fail before staging.
    for path in sorted(set(git("ls-files", "-z", "--cached", "--others", "--exclude-standard").split("\0"))):
        if not path or not included(path):
            continue
        try:
            text = (ROOT / path).read_text(encoding="utf-8")
        except (FileNotFoundError, IsADirectoryError, UnicodeDecodeError):
            continue
        count = count_lines(text)
        if count:
            counts[path] = count
    return counts


def staged_count(path: str) -> int:
    """Count matching lines in the index, which a partial commit publishes."""
    result = subprocess.run(
        ["git", "show", f":{path}"], cwd=ROOT, capture_output=True, text=True, errors="replace"
    )
    return count_lines(result.stdout) if result.returncode == 0 else 0


def write_baseline(counts: dict[str, int]) -> None:
    BASELINE.write_text(json.dumps(dict(sorted(counts.items())), indent=2) + "\n", encoding="utf-8")


def check_tree(update: bool) -> int:
    counts = current_counts()
    if not BASELINE.exists():
        if not update:
            print(f"missing baseline: {BASELINE.relative_to(ROOT)}", file=sys.stderr)
            return 1
        write_baseline(counts)
        print(f"tracker references: baseline created with {sum(counts.values())} lines")
        return 0
    baseline: dict[str, int] = json.loads(BASELINE.read_text(encoding="utf-8"))
    if update:
        baseline = {
            path: min(limit, max(counts.get(path, 0), staged_count(path)))
            for path, limit in baseline.items()
        }
        baseline = {path: limit for path, limit in baseline.items() if limit}
        write_baseline(baseline)

    risen = [
        (path, count, baseline.get(path, 0))
        for path, count in sorted(counts.items())
        if count > baseline.get(path, 0)
    ]
    if risen:
        print("tracker references increased:", file=sys.stderr)
        for path, count, limit in risen:
            print(f"  {path}: {count} matching lines, baseline {limit}", file=sys.stderr)
        print(
            "Describe the behavior instead of citing a requirement number or plan.",
            file=sys.stderr,
        )
        return 1
    slack = sum(limit - counts.get(path, 0) for path, limit in baseline.items())
    print(f"tracker references: {sum(counts.values())} baselined lines in {len(counts)} files")
    if slack:
        print(f"  {slack} baselined lines are gone; --update lowers the baseline once they are committed")
    return 0


def check_staged(patterns: list[tuple[re.Pattern[str], str]]) -> int:
    diff = git("diff", "--cached", "-U0", "--no-color", "--no-ext-diff", "--diff-filter=ACMR")
    findings: list[str] = []
    path = ""
    line_number = 0
    for line in diff.splitlines():
        if line.startswith("+++ "):
            path = line[6:] if line.startswith("+++ b/") else ""
        elif line.startswith("@@"):
            hunk = re.match(r"@@ -\S+ \+(\d+)", line)
            line_number = int(hunk[1]) if hunk else 0
        elif line.startswith("+") and not line.startswith("+++"):
            if path and included(path):
                kind = match(line[1:], patterns)
                if kind:
                    findings.append(f"  {path}:{line_number}: {kind}: {line[1:].strip()[:120]}")
            line_number += 1
    if findings:
        print("staged lines cite tracker or planning identifiers:", file=sys.stderr)
        print("\n".join(findings), file=sys.stderr)
        return 1
    return 0


def check_message(path: Path, patterns: list[tuple[re.Pattern[str], str]]) -> int:
    findings = []
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        if re.fullmatch(r"# -{24} >8 -{24}", line):
            break
        if line.startswith("#"):
            continue
        kind = match(line, patterns)
        if kind:
            findings.append(f"  {kind}: {line.strip()[:120]}")
    if findings:
        print("commit message cites tracker or planning identifiers:", file=sys.stderr)
        print("\n".join(findings), file=sys.stderr)
        return 1
    return 0


def main() -> int:
    arguments = sys.argv[1:]
    if arguments == ["--staged"]:
        return check_staged(PATTERNS + local_patterns())
    if len(arguments) == 2 and arguments[0] == "--message":
        return check_message(Path(arguments[1]), PATTERNS + local_patterns())
    if arguments in ([], ["--update"]):
        return check_tree(update=bool(arguments))
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
