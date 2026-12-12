# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Report host disk usage and clean expired CrowDB build cache entries."""

import os
from pathlib import Path
import shutil
import stat
import subprocess
import time

from clean_tmp import process_paths


# Scratch batches may contain Git worktrees next to these generated outputs.
BATCH_OUTPUTS = (
    'target', 'config-check', 'compat-check', 'dataset-doc',
    'config-runs', 'oci-data', 'r268-v2-runs',
)


def roots():
    home = Path.home()
    codex = Path(os.environ.get('CODEX_HOME') or home / '.codex').expanduser()
    return home / '.cache/crowdb-build', codex / 'worktrees'


def report(cache, worktrees):
    existing = []
    for root in (cache, worktrees):
        if not root.is_dir():
            print(f'[clean] {root} (missing)', flush=True)
            continue
        existing.append(root)
        print(f'[clean] Allocated disk usage under {root}', flush=True)
        result = subprocess.run(['du', '-xhd', '1', str(root.resolve())],
                                check=False, stderr=subprocess.DEVNULL)
        if result.returncode:
            print(f'[clean] Disk usage may be incomplete for {root}', flush=True)
    subprocess.run(['df', '-h', *(str(root.resolve()) for root in existing or [Path.home()])], check=False)


def contains_git_marker(directory):
    marker = directory / '.git'
    return (marker.exists() or marker.is_symlink()
            or ((directory / 'HEAD').is_file() and (directory / 'config').is_file()
                and (directory / 'objects').is_dir() and (directory / 'refs').is_dir()))


def stale(directory, cutoff):
    def fail(error):
        raise error

    for parent, directories, files in os.walk(directory, onerror=fail):
        if ('.git' in directories or '.git' in files
                or {'HEAD', 'config'} <= set(files) and {'objects', 'refs'} <= set(directories)):
            return False
        parent = Path(parent)
        if not os.access(parent, os.W_OK | os.X_OK):
            raise PermissionError(f'cannot remove entries in {parent}')
        for name in (*directories, *files):
            if (parent / name).lstat().st_mtime_ns > cutoff:
                return False
    return True


def prune(cache, *, days, mounts, bind_sources, dry_run):
    if cache.resolve() != cache or cache.stat().st_uid != os.getuid():
        raise ValueError(f'Expected a user-owned build cache without symlinks: {cache}')
    cutoff = time.time_ns() - days * 86400 * 10**9
    in_use = process_paths() | mounts
    action = 'Would remove' if dry_run else 'Removed'
    print(f'[clean] CrowDB build cache retention: {days} days', flush=True)
    for batch in sorted(cache.iterdir()):
        if batch.is_symlink() or not batch.is_dir() or contains_git_marker(batch):
            continue
        outputs = [batch / name for name in BATCH_OUTPUTS if (batch / name).is_dir()]
        for path in outputs or [batch]:
            try:
                metadata = path.lstat()
                if (not stat.S_ISDIR(metadata.st_mode) or metadata.st_uid != os.getuid()
                        or metadata.st_mtime_ns > cutoff):
                    continue
                if (any(current.is_relative_to(path) for current in in_use)
                        or any(path.is_relative_to(source) or source.is_relative_to(path)
                               for source in bind_sources)
                        or any(path == mount or mount.is_relative_to(cache) and path.is_relative_to(mount)
                               for mount in mounts)):
                    print(f'[clean] Skipped build cache in use: {path}', flush=True)
                    continue
                if not stale(path, cutoff):
                    continue
                if not dry_run:
                    if not os.path.samestat(metadata, path.lstat()):
                        continue
                    shutil.rmtree(path)
                print(f'[clean] {action} expired build cache: {path}', flush=True)
            except FileNotFoundError:
                continue
            except OSError as error:
                print(f'[clean] Skipped build cache {path}: {error}', flush=True)
