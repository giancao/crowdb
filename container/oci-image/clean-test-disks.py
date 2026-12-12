#!/usr/bin/env python3
# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Clean CrowDB build caches, temporary files, or disks from completed E2E runs."""

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tempfile

import clean_build_cache
import clean_tmp
from docker_local_state import Docker
from host_data_cleanup import mount_paths

RUN = re.compile(r'run-[0-9a-f]{32}')
DISK = re.compile(r'crowdb-e2e-[0-9a-f]{32}/nodes/node[0-9]+/data/disk-[0-9]+\.dat')


def owned_directory(path):
    try:
        metadata = path.lstat()
    except (FileNotFoundError, PermissionError):
        return False
    return stat.S_ISDIR(metadata.st_mode) and metadata.st_uid == os.getuid()


def temporary_runs(roots):
    # Local test drivers put runs directly under their scratch directory, in
    # an artifacts directory, or in an archived batch below artifacts.
    for root in dict.fromkeys(path.resolve() for path in roots):
        for scratch in sorted(root.glob('crowdb-*')):
            if not owned_directory(scratch):
                continue
            for pattern in ('run-*', '*/run-*', 'artifacts/*/run-*'):
                for run in sorted(scratch.glob(pattern)):
                    if RUN.fullmatch(run.name) and owned_directory(run) and run.resolve() == run:
                        yield run


def completed_runs(directories, *, automatic=False):
    seen = set()
    for directory in directories:
        try:
            directory = directory.resolve(strict=True)
        except FileNotFoundError:
            if automatic:
                continue
            raise
        if not directory.is_dir():
            raise ValueError(f'Expected an E2E run or artifacts directory: {directory}')
        candidates = [directory] if RUN.fullmatch(directory.name) else sorted(directory.glob('run-*'))
        for run in candidates:
            if run.is_symlink() or not run.is_dir() or not RUN.fullmatch(run.name) or run in seen:
                continue
            seen.add(run)
            files = [run / name for name in ('identity.json', 'results.json', 'timing.json')]
            if not all(path.is_file() and not path.is_symlink() for path in files):
                continue
            try:
                identity, report, timing = (json.loads(path.read_text()) for path in files)
            except (FileNotFoundError, json.JSONDecodeError):
                continue
            if (all(isinstance(value, dict) for value in (identity, report, timing))
                    and 'layer' in identity and isinstance(report.get('cases'), list)
                    and timing.get('status') in ('pass', 'failed') and report.get('timings') == timing):
                yield run


def docker_bind_sources(docker):
    containers = docker.call('ps', '-aq', '--no-trunc').splitlines()
    if not containers:
        return set()
    return {Path(mount['Source']).resolve()
            for container in json.loads(docker.call('container', 'inspect', *containers))
            for mount in container.get('Mounts', []) if mount.get('Type') == 'bind'}


def clean(disks):
    sudo_paths = []
    for path, _ in disks:
        try:
            path.unlink(missing_ok=True)
        except PermissionError:
            sudo_paths.append(str(path))
    if sudo_paths:
        # Some node data directories belong to the UID inside the container.
        for start in range(0, len(sudo_paths), 128):
            subprocess.run(['sudo', 'rm', '-f', '--', *sudo_paths[start:start + 128]], check=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dry-run', action='store_true', help='list cleanup candidates without deleting files')
    scope = parser.add_mutually_exclusive_group()
    scope.add_argument('--tmp-only', action='store_true', help='clean CrowDB paths in host temporary directories')
    scope.add_argument('--build-cache', action='store_true', help='clean expired CrowDB build cache entries')
    scope.add_argument('--report-build-cache', action='store_true', help='report cache and Codex worktree usage')
    parser.add_argument('--max-age-days', type=int, help='retain build outputs modified within this many days (default: 30)')
    parser.add_argument('directories', nargs='*', type=Path,
                        help='E2E run or artifacts directories (default: CrowDB temporary runs)')
    args = parser.parse_args(argv)
    if args.max_age_days is not None and (not args.build_cache or args.max_age_days < 1):
        parser.error('--max-age-days requires --build-cache and a positive number of days')
    if args.build_cache or args.report_build_cache:
        if args.directories:
            parser.error('build cache commands use the home cache directory')
        cache, worktrees = clean_build_cache.roots()
        clean_build_cache.report(cache, worktrees)
        if args.build_cache and cache.is_dir():
            sources = docker_bind_sources(Docker()) if shutil.which('docker') else set()
            clean_build_cache.prune(cache, days=args.max_age_days or 30, mounts=mount_paths(),
                                    bind_sources=sources, dry_run=args.dry_run)
        return
    roots = (Path(tempfile.gettempdir()), Path('/tmp'))
    if args.tmp_only:
        if args.directories:
            parser.error('--tmp-only uses the host temporary directories')
        try:
            sources = docker_bind_sources(Docker()) if shutil.which('docker') else set()
            mounts = mount_paths()
        except (OSError, RuntimeError, subprocess.SubprocessError) as error:
            print(f'Skipped temporary path cleanup: cannot verify mounts ({error})', file=sys.stderr)
            return
        clean_tmp.clean(Path('/tmp'), mounts=mounts, bind_sources=sources, dry_run=args.dry_run)
        return
    automatic = not args.directories
    directories = args.directories or temporary_runs(roots)
    runs = list(completed_runs(directories, automatic=automatic))
    if not runs:
        print('No completed Docker bridge E2E runs found')
        return
    docker = Docker()
    try:
        identity = docker.identity()
        sources = docker_bind_sources(docker)
        mounts = mount_paths()
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        if not automatic:
            raise
        print(f'Skipped temporary E2E disk cleanup: cannot verify mounts ({error})', file=sys.stderr)
        return
    for run in runs:
        if any(run.is_relative_to(source) or source.is_relative_to(run) for source in sources):
            print(f'Skipped E2E run with Docker bind mounts: {run}')
            continue
        if any(mount.is_relative_to(run) for mount in mounts):
            print(f'Skipped E2E run with host mounts: {run}')
            continue
        disks = []
        for path in sorted(run.glob('crowdb-e2e-*/nodes/node*/data/disk-*.dat')):
            if not DISK.fullmatch(path.relative_to(run).as_posix()) or path.resolve() != path:
                continue
            try:
                metadata = path.lstat()
            except FileNotFoundError:
                continue
            if stat.S_ISREG(metadata.st_mode):
                disks.append((path, metadata.st_blocks * 512))
        if automatic and not disks:
            continue
        if docker.identity() != identity:
            raise ValueError('Docker endpoint/context changed during E2E disk cleanup')
        if not args.dry_run:
            clean(disks)
        action = 'Would remove' if args.dry_run else 'Removed'
        gib = sum(size for _, size in disks) / 1024**3
        print(f'{action} {len(disks)} test disks ({gib:.2f} GiB allocated): {run}', flush=True)


if __name__ == '__main__':
    try:
        main()
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        print(str(error), file=sys.stderr)
        sys.exit(1)
