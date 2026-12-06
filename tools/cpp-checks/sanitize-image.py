#!/usr/bin/env python3
# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Add the actual instrumented servers and their libraries to a node image."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import uuid

ENTRYPOINT = 'crowdb-paxos-kv-server'


def run(*args):
    return subprocess.check_output(args, text=True, stderr=subprocess.STDOUT).strip()


def stage(binary, destination):
    symbols = run('readelf', '--dyn-syms', '--wide', str(binary))
    if '__asan_init' not in symbols:
        raise ValueError(f'{binary.name} does not link ASan; build with CROWDB_ASAN=1')
    shutil.copy2(binary, destination / 'bin' / binary.name)
    dependencies = run('ldd', str(binary))
    with (destination / 'dependencies.txt').open('a') as record:
        record.write(f'{binary}\n{dependencies}\n')
    if 'not found' in dependencies:
        raise ValueError(dependencies)
    # Package non-system runtime dependencies, including the exact ASan runtime.
    roots = [Path(os.environ['CONDA_PREFIX']).resolve(), binary.parent.resolve()]
    for line in dependencies.splitlines():
        parts = line.split()
        if len(parts) >= 3 and parts[1] == '=>' and parts[2].startswith('/'):
            path = Path(parts[2]).resolve()
            if any(path.is_relative_to(root) for root in roots):
                shutil.copy2(path, destination / 'lib' / parts[0])


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--binary', type=Path, required=True, action='append',
                   help='an instrumented server; repeat for each one the image replaces')
    p.add_argument('--base-image', required=True)
    p.add_argument('--output', type=Path, required=True)
    args = p.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    for directory in ('bin', 'lib'):
        (args.output / directory).mkdir()
    for binary in args.binary:
        stage(binary.resolve(), args.output)
    if not (args.output / 'bin' / ENTRYPOINT).is_file():
        raise ValueError(f'the image starts {ENTRYPOINT}; stage it with --binary')
    asan = [p.name for p in (args.output / 'lib').iterdir() if p.name.startswith('libasan.so')]
    if len(asan) != 1:
        raise ValueError('expected one linked ASan library')
    base_metadata = run('docker', 'image', 'inspect', args.base_image)
    (args.output / 'base-image.json').write_text(base_metadata + '\n')
    base = json.loads(base_metadata)[0]['Id']
    # BuildKit interprets a bare sha256 ID as a registry repository. A unique
    # local tag pins this build's base without racing a user-managed tag.
    local_base = 'crowdb-sanitizer-base:' + uuid.uuid4().hex
    # Each instrumented server also takes the place of the base image's program,
    # so a caller that starts /opt/crowdb/bin/<program> runs the instrumented one.
    # A program the image does not replace runs with the preloaded ASan runtime only.
    (args.output / 'Dockerfile').write_text(f'''FROM {local_base}
COPY bin /opt/crowdb/asan/bin
COPY lib /opt/crowdb/asan/lib
RUN mkdir -p /opt/crowdb/data/asan \\
    && for program in /opt/crowdb/asan/bin/*; do ln -sf "$program" "/opt/crowdb/bin/$(basename "$program")"; done
LABEL crowdb.sanitizer="address"
ENV LD_LIBRARY_PATH="/opt/crowdb/asan/lib:/opt/crowdb/lib" \\
    LD_PRELOAD="/opt/crowdb/asan/lib/{asan[0]}" \\
    ASAN_OPTIONS="detect_leaks=1:abort_on_error=0:log_path=/opt/crowdb/data/asan/report"
ENTRYPOINT ["/opt/crowdb/asan/bin/{ENTRYPOINT}"]
''')
    run('docker', 'tag', base, local_base)
    try:
        subprocess.run(['docker', 'build', '--iidfile', str(args.output / 'image-id'), str(args.output)], check=True)
    finally:
        run('docker', 'image', 'rm', local_base)


if __name__ == '__main__':
    main()
