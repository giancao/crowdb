#!/usr/bin/env bash
# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
set -euo pipefail
cd "${PIXI_PROJECT_ROOT:?}"

jobs=$(getconf _NPROCESSORS_ONLN)
tree_targets=()
rpc_targets=()
diskio_targets=()
if [[ ${1:-} == --tests-only ]]; then
    tree_targets=(--target crowdb_tree_tests crowdbcommon_tests)
    # The Rust transport tests launch this C++ server in both scheduler modes.
    rpc_targets=(--target crowdb_rpc_tests crowdb-rpc-fb-server)
    diskio_targets=(--target crowdb_diskio_tests)
fi

cmake -S lib/crowdb-tree -B lib/crowdb-tree/build -DCMAKE_BUILD_TYPE=Release -DCROWDB_TREE_TEST_UTIL=ON
cmake --build lib/crowdb-tree/build --parallel "$jobs" "${tree_targets[@]}"
if [[ ${1:-} != --tests-only ]]; then
    cmake --build lib/crowdb-tree/build --parallel "$jobs" --target crowdb_rpc_tests
fi
cmake -S lib/crowdb-rpc -B lib/crowdb-rpc/build -DCMAKE_BUILD_TYPE=Release -DCROWDB_RPC_TEST_UTIL=ON
cmake --build lib/crowdb-rpc/build --parallel "$jobs" "${rpc_targets[@]}"
cmake -S app/crowdb-diskio -B app/crowdb-diskio/build -DCMAKE_BUILD_TYPE=Release
cmake --build app/crowdb-diskio/build --parallel "$jobs" "${diskio_targets[@]}"
