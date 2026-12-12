#!/usr/bin/env python3
import os
import platform
import re
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

# Each entry: (source dirs, build dir for compile_commands.json).
# The build dir must have CMAKE_EXPORT_COMPILE_COMMANDS=ON so
# clang-tidy can find the compile flags.
SOURCE_TREES = [
    (
        [
            Path("lib/crowdb-tree/src"),
            Path("lib/crowdb-tree/include"),
            Path("lib/crowdb-tree/tests"),
            Path("lib/crowdb-tree/bench"),
            Path("lib/crowdb-common/cpp"),
        ],
        "lib/crowdb-tree/build",
    ),
    (
        [
            Path("lib/crowdb-rpc/src"),
            Path("lib/crowdb-rpc/include"),
            Path("lib/crowdb-rpc/tests"),
            # Public C++ protocol headers are consumed through crowdb-rpc's
            # exported include path and therefore use its compile commands.
            Path("lib/crowdb-protocol/cpp/include"),
        ],
        "lib/crowdb-rpc/build",
    ),
    (
        [
            Path("app/crowdb-diskio/src"),
            Path("app/crowdb-diskio/tests"),
        ],
        "app/crowdb-diskio/build",
    ),
]
EXTENSIONS = {".cpp", ".h"}
DEFAULT_BATCH_SIZE = 3
DEFAULT_JOBS = 10
EXCLUDE_HEADER_FILTER = r"(^|.*/)(\.pixi|usr/include|usr/local/include|third-party)/.*"
TEST_PATH_MARKER = "/tests/"
DIAGNOSTIC_RE = re.compile(r"^.*:\d+:\d+: (?:fatal error|error|warning|remark):")
FINDING_RE = re.compile(r"^(?P<path>[^\s:][^:\n]*):\d+:\d+: (?:fatal error|error|warning):", re.MULTILINE)
# Files with diagnostics that predate enforcement. With
# CT_LINT_WARNINGS_AS_ERRORS=1 their warnings do not fail the run; every other
# file is strict. A listed file that lints clean must leave the list.
DEBT_LIST = Path("tools/cpp-checks/tree-lint-debt.txt")

# Files that are Linux-only (guarded by CROWDB_TREE_HAVE_LIBURING). clang-tidy
# cannot process them on macOS (reactor.h has a #error when liburing is
# absent), so they are skipped when liburing is not found by CMake.
LIBURING_GATED_FILES = {
    "lib/crowdb-tree/include/crowdb-tree/reactor.h",
    "lib/crowdb-tree/src/reactor.cpp",
    "lib/crowdb-tree/src/page_store/local/async_page_disk_store.cpp",
    "lib/crowdb-tree/tests/unit/reactor_test.cpp",
}

# Files that are Linux-only (guarded by CROWDB_RPC_HAVE_RDMA). clang-tidy
# cannot process them on macOS (ibverbs headers absent), so they are
# skipped when RDMA is not found by CMake.
RDMA_GATED_FILES = {
    "lib/crowdb-rpc/include/crowdb-rpc/rdma_transport.h",
    "lib/crowdb-rpc/src/rdma_buffer_pool.cpp",
    "lib/crowdb-rpc/src/rdma_transport.cpp",
}

# Platform-only transport engines (lib/crowdb-rpc/CMakeLists.txt removes them
# from the build on the wrong platform). clang-tidy cannot process them when
# the kernel headers are absent, so skip them off their native platform:
# kqueue is macOS/BSD-only; epoll is Linux-only.
KQUEUE_GATED_FILES = {
    "lib/crowdb-rpc/src/transport/kqueue/kqueue_engine.cpp",
}
EPOLL_GATED_FILES = {
    "lib/crowdb-rpc/src/transport/epoll/epoll_engine.cpp",
}


def liburing_available() -> bool:
    """Check the CMake cache for liburing (set by lib/crowdb-tree/CMakeLists.txt)."""
    cache = Path("lib/crowdb-tree/build/CMakeCache.txt")
    if not cache.exists():
        return True  # no build dir — don't skip (let clang-tidy report the real error)
    text = cache.read_text()
    return "LIBURING_INCLUDE_DIR:PATH=LIBURING_INCLUDE_DIR-NOTFOUND" not in text


def rdma_available() -> bool:
    """Check the CMake cache for RDMA (set by lib/crowdb-rpc/CMakeLists.txt)."""
    cache = Path("lib/crowdb-rpc/build/CMakeCache.txt")
    if not cache.exists():
        return True  # no build dir — don't skip
    text = cache.read_text()
    return "CROWDB_RPC_HAVE_RDMA:INTERNAL=TRUE" in text


def collect_files(selected: set[str] | None = None) -> list[tuple[str, str]]:
    """Return list of (filepath, build_dir) pairs."""
    skip_liburing = not liburing_available()
    skip_rdma = not rdma_available()
    # kqueue is macOS/BSD-only; epoll is Linux-only. Mirror the CMake
    # CMAKE_SYSTEM_NAME gating in lib/crowdb-rpc/CMakeLists.txt.
    skip_kqueue = platform.system() != "Darwin"
    skip_epoll = platform.system() != "Linux"
    files: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for dirs, build_dir in SOURCE_TREES:
        for root in dirs:
            if not root.exists():
                continue
            for path in root.rglob("*"):
                if path.is_file() and path.suffix in EXTENSIONS:
                    posix = path.as_posix()
                    if selected is not None and posix not in selected:
                        continue
                    if skip_liburing and posix in LIBURING_GATED_FILES:
                        continue
                    if skip_rdma and posix in RDMA_GATED_FILES:
                        continue
                    if skip_kqueue and posix in KQUEUE_GATED_FILES:
                        continue
                    if skip_epoll and posix in EPOLL_GATED_FILES:
                        continue
                    item = (posix, build_dir)
                    if item not in seen:
                        seen.add(item)
                        files.append(item)
    files.sort()
    return files


def debt_files() -> set[str]:
    if not DEBT_LIST.exists():
        return set()
    lines = (line.strip() for line in DEBT_LIST.read_text().splitlines())
    return {line for line in lines if line and not line.startswith("#")}


def run_batch(batch: list[tuple[str, str]], strict: bool) -> subprocess.CompletedProcess[str]:
    # All files in a batch share the same build dir (grouped by caller).
    build_dir = batch[0][1]
    filepaths = [f for f, _ in batch]
    # Restrict header diagnostics to the files being linted in this batch.
    # Shared project headers are otherwise reported once for every source
    # file that includes them, while each header is still linted directly in
    # its own batch.
    batch_header_filter = r"^(?:" + "|".join(re.escape(str(Path(f).resolve())) for f in filepaths) + r")$"
    extra_args = ["--extra-arg=-Wno-unknown-warning-option"]
    if strict:
        extra_args.append("--warnings-as-errors=*")
    fix_checks = os.environ.get("CT_LINT_FIX_CHECKS")
    if fix_checks:
        # Apply the fix-its of the named checks only. -w keeps compiler fix-its
        # out. Run headers before sources, one job at a time, so no translation
        # unit reads a header while another run rewrites it.
        extra_args += [f"--checks=-*,{fix_checks}", "--fix", "--extra-arg=-w"]
    if any(TEST_PATH_MARKER in f"/{filepath}/" for filepath in filepaths):
        # GoogleTest assertions expand into several nested macros. Keep the
        # test source diagnostic, but avoid dumping the whole third-party
        # macro backtrace for every analyzer warning.
        extra_args.append("--extra-arg=-fmacro-backtrace-limit=1")
    cache = Path(build_dir) / "CMakeCache.txt"
    if cache.exists():
        for line in cache.read_text().splitlines():
            if line.startswith("LIBURING_INCLUDE_DIR:PATH="):
                include_dir = line.partition("=")[2]
                if include_dir and not include_dir.endswith("-NOTFOUND"):
                    extra_args.append(f"--extra-arg=-isystem{include_dir}")
                break
    # compile_commands.json is generated by the conda gcc build, which can
    # carry GCC-only -Wno-<flag> options (e.g. -Wno-stringop-overflow) that
    # clang does not recognize. Under the build's -Werror, clang-tidy would
    # promote the "unknown warning option" diagnostic to a hard error.
    # -Wno-unknown-warning-option silences it so clang-tidy can proceed.
    return subprocess.run(
        [
            "clang-tidy",
            "-p",
            build_dir,
            "--quiet",
            f"--header-filter={batch_header_filter}",
            f"--exclude-header-filter={EXCLUDE_HEADER_FILTER}",
            *extra_args,
            *filepaths,
        ],
        text=True,
        capture_output=True,
    )


def format_output(output: str, compact_tests: bool) -> str:
    output = re.sub(
        r"^\[\d+/\d+\](?: \(\d+/\d+\))? Processing file .*?\r?\n",
        "",
        output,
        flags=re.MULTILINE,
    )
    if not compact_tests:
        return output

    # Analyzer notes from GoogleTest assertions are mostly macro expansion
    # backtraces. Keep the warning's source and caret, but omit only notes
    # attached to warnings; errors retain their complete diagnostic context.
    compacted: list[str] = []
    warning_tail = ""
    for line in output.splitlines(keepends=True):
        if DIAGNOSTIC_RE.match(line):
            warning_tail = "warning" if " warning:" in line else "other"
            compacted.append(line)
        elif warning_tail == "warning" and (" note:" in line or line.lstrip().startswith("note:")):
            warning_tail = "notes"
        elif warning_tail != "notes":
            compacted.append(line)
    return "".join(compacted)


def changed_files(arguments: list[str]) -> set[str] | None:
    """Resolve `--staged` or `--since REV` to the changed files in the linted trees."""
    if arguments == ["--staged"]:
        command = ["git", "diff", "--cached", "--name-only", "--diff-filter=ACMR"]
    elif len(arguments) == 2 and arguments[0] == "--since":
        command = ["git", "diff", "--name-only", "--diff-filter=ACMR", arguments[1], "HEAD"]
    else:
        return None
    names = subprocess.run(command, check=True, capture_output=True, text=True).stdout.splitlines()
    roots = [root for dirs, _ in SOURCE_TREES for root in dirs]
    return {
        name
        for name in names
        if Path(name).suffix in EXTENSIONS and any(Path(name).is_relative_to(root) for root in roots)
    }


def main() -> int:
    batch_size = max(1, int(os.environ.get("CT_LINT_BATCH_SIZE", str(DEFAULT_BATCH_SIZE))))
    default_jobs = min(DEFAULT_JOBS, os.cpu_count() or DEFAULT_JOBS)
    jobs = max(1, int(os.environ.get("CT_LINT_JOBS", str(default_jobs))))
    changed = changed_files(sys.argv[1:])
    selected = changed if changed is not None else {str(Path(path)) for path in sys.argv[1:]} or None
    if changed is not None and not changed:
        return 0
    files = collect_files(selected)
    if selected is not None and changed is None:
        found = {path for path, _ in files}
        # A file gated off this platform is skipped, not unsupported.
        gated = LIBURING_GATED_FILES | RDMA_GATED_FILES | KQUEUE_GATED_FILES | EPOLL_GATED_FILES
        missing = sorted(selected - found - gated)
        if missing:
            sys.stderr.write(f"tree-lint: unsupported or missing files: {', '.join(missing)}\n")
            return 2
    if not files:
        return 0

    # Group by build dir so each batch uses the correct compile_commands.json.
    by_build: dict[str, list[tuple[str, str]]] = {}
    for f in files:
        by_build.setdefault(f[1], []).append(f)
    for build_dir in by_build:
        if not (Path(build_dir) / "compile_commands.json").exists():
            sys.stderr.write(
                f"tree-lint: {build_dir}/compile_commands.json is missing; "
                "run `pixi run build-native` first\n"
            )
            return 2

    strict = os.environ.get("CT_LINT_WARNINGS_AS_ERRORS") == "1"
    debt = debt_files() if strict else set()
    # Each batch is (files, enforced): listed debt files run apart from the strict ones.
    batches: list[tuple[list[tuple[str, str]], bool]] = []
    for file_list in by_build.values():
        for enforced in (True, False):
            group = [f for f in file_list if (f[0] not in debt) == enforced]
            for i in range(0, len(group), batch_size):
                batches.append((group[i : i + batch_size], enforced))

    exit_code = 0
    root = Path.cwd().resolve()
    debt_warnings = 0
    debt_with_findings: set[str] = set()
    debt_linted: set[str] = set()

    with ThreadPoolExecutor(max_workers=jobs) as executor:
        futures = [executor.submit(run_batch, batch, strict and enforced) for batch, enforced in batches]
        future_batches = dict(zip(futures, batches))
        for future in as_completed(futures):
            result = future.result()
            batch, enforced = future_batches[future]
            if strict and not enforced and result.returncode == 0:
                # Unenforced warnings are counted, not printed.
                debt_linted.update(path for path, _ in batch)
                for finding in FINDING_RE.finditer(result.stdout):
                    path = Path(finding["path"]).resolve()
                    if path.is_relative_to(root):
                        debt_with_findings.add(path.relative_to(root).as_posix())
                        debt_warnings += 1
                continue
            compact_tests = any(TEST_PATH_MARKER in f"/{filepath}/" for filepath, _ in batch)
            if result.stdout:
                sys.stdout.write(format_output(result.stdout, compact_tests))
            if result.stderr:
                sys.stderr.write(format_output(result.stderr, compact_tests))
            if result.returncode != 0 and exit_code == 0:
                exit_code = result.returncode

    if debt_warnings:
        print(
            f"tree-lint: {debt_warnings} warnings in {len(debt_with_findings)} files listed in "
            f"{DEBT_LIST} are not enforced"
        )
    clean = sorted(debt_linted - debt_with_findings)
    if clean:
        sys.stderr.write(f"tree-lint: these files lint clean; remove them from {DEBT_LIST}:\n")
        for path in clean:
            sys.stderr.write(f"  {path}\n")
        exit_code = exit_code or 1

    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
