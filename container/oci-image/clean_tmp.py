# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Clean user-owned crowdb-* entries directly under /tmp."""

import fcntl
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess

RPC_LOCK = re.compile(r'crowdb-rpc-port-[0-9]+\.lock')


def process_paths():
    paths = set()
    for process in Path('/proc').glob('[0-9]*'):
        if process.name == str(os.getpid()):
            continue
        try:
            for argument in (process / 'cmdline').read_bytes().split(b'\0'):
                value = os.fsdecode(argument.partition(b'=')[2] if b'=' in argument else argument)
                if value.startswith('/'):
                    paths.add(Path(os.path.normpath(value)))
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            pass
        for link in (process / 'cwd', process / 'exe', *(process / 'fd').glob('*')):
            try:
                value = os.readlink(link)
            except (FileNotFoundError, ProcessLookupError, PermissionError):
                continue
            if value.startswith('/'):
                paths.add(Path(value))
    return paths


def git_state(path):
    unreadable = False

    def mark_unreadable(error):
        nonlocal unreadable
        if not isinstance(error, FileNotFoundError):
            unreadable = True

    for _, directories, files in os.walk(path, onerror=mark_unreadable):
        if '.git' in directories or '.git' in files:
            return 'git'
        if 'HEAD' in files and 'config' in files and 'objects' in directories and 'refs' in directories:
            return 'git'
    return 'unreadable' if unreadable else 'clear'


def remove_directory(path, *, verify_with_sudo):
    if verify_with_sudo:
        # Check restricted subdirectories before deleting anything. HEAD also
        # catches bare repositories whose contents we could not inspect.
        markers = subprocess.run(['sudo', 'find', str(path), '-xdev',
                                  '(', '-name', '.git', '-o', '-name', 'HEAD', ')', '-print', '-quit'],
                                 check=True, capture_output=True, text=True).stdout
        if markers:
            return False
    try:
        shutil.rmtree(path)
    except PermissionError:
        subprocess.run(['sudo', 'rm', '-rf', '--one-file-system', '--', str(path)], check=True)
    return True


def clean_rpc_lock(path, *, dry_run):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return False
        if not os.path.samestat(os.fstat(stream.fileno()), path.lstat()):
            return False
        if not dry_run:
            path.unlink()
    return True


def clean(root, *, mounts, bind_sources, dry_run):
    in_use = process_paths() | mounts
    action = 'Would remove' if dry_run else 'Removed'
    lock_count = 0
    for path in sorted(root.resolve().glob('crowdb-*')):
        try:
            metadata = path.lstat()
            if metadata.st_uid != os.getuid():
                continue
            if (any(current.is_relative_to(path) for current in in_use)
                    or any(source.is_relative_to(path) or path.is_relative_to(source)
                           for source in bind_sources)):
                print(f'Skipped temporary path in use: {path}')
                continue
            if stat.S_ISDIR(metadata.st_mode):
                status = git_state(path)
                if status == 'git' or (not dry_run and not remove_directory(
                        path, verify_with_sudo=status == 'unreadable')):
                    print(f'Skipped temporary path containing Git data: {path}')
                    continue
                if dry_run and status == 'unreadable':
                    print(f'Would remove after privileged Git check: {path}')
                    continue
            elif stat.S_ISREG(metadata.st_mode) and RPC_LOCK.fullmatch(path.name):
                lock_count += clean_rpc_lock(path, dry_run=dry_run)
                continue
            elif stat.S_ISREG(metadata.st_mode) or stat.S_ISLNK(metadata.st_mode):
                if not dry_run:
                    path.unlink()
            else:
                continue
            print(f'{action} temporary path: {path}')
        except FileNotFoundError:
            continue
    print(f'{action} {lock_count} idle RPC port lock files', flush=True)
