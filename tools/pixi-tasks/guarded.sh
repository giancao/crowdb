#!/usr/bin/env bash
# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.

# Run a command inside a memory-capped systemd user scope, so the kernel kills
# a runaway build or test before it exhausts a host without swap.
#   CROWDB_GUARD_MEMORY_MAX  scope memory limit (default 20G)
#   CARGO_BUILD_JOBS         Cargo parallelism inside the scope (default 8)
set -euo pipefail

if [[ $# -eq 0 ]]; then
    echo "usage: guarded.sh COMMAND [ARG...]" >&2
    exit 2
fi

export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-8}"

# A nested call already runs inside the outer scope.
if [[ -n ${CROWDB_GUARDED:-} ]]; then
    exec "$@"
fi
if ! command -v systemd-run >/dev/null || ! command -v choom >/dev/null ||
    ! systemd-run --user --scope -q true 2>/dev/null; then
    echo "guarded: no systemd user scope available; running without a memory limit" >&2
    exec "$@"
fi

export CROWDB_GUARDED=1
exec systemd-run --user --scope -q \
    -p "MemoryMax=${CROWDB_GUARD_MEMORY_MAX:-20G}" -p MemorySwapMax=0 \
    choom -n 1000 -- "$@"
