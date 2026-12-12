#!/usr/bin/env bash
# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
set -euo pipefail
cd "${PIXI_PROJECT_ROOT:?}"

jobs=$(getconf _NPROCESSORS_ONLN)
mode=${1:-all}
tree_targets=()
rpc_targets=()
diskio_targets=()
case "$mode" in
    --tests-only|--tree-only|--rpc-diskio-only)
        tree_targets=(--target crowdb_tree_tests crowdbcommon_tests)
        # The Rust transport tests launch this C++ server in both scheduler modes.
        rpc_targets=(--target crowdb_rpc_tests crowdb-rpc-fb-server)
        diskio_targets=(--target crowdb_diskio_tests)
        ;;
    --configure-only|all) ;;
    *)
        echo "unsupported build-cpp.sh mode: $mode" >&2
        exit 2
        ;;
esac

cmake_extra=()
if [[ -n "${CROWDB_CPP_RELEASE_FLAGS:-}" ]]; then
    cmake_extra+=(-DCMAKE_CXX_FLAGS_RELEASE="${CROWDB_CPP_RELEASE_FLAGS}")
fi

if [[ "$mode" == all || "$mode" == --tests-only || "$mode" == --tree-only || "$mode" == --configure-only ]]; then
    cmake -S lib/crowdb-tree -B lib/crowdb-tree/build -DCMAKE_BUILD_TYPE=Release -DCROWDB_TREE_TEST_UTIL=ON "${cmake_extra[@]}"
    if [[ "$mode" != --configure-only ]]; then
        cmake --build lib/crowdb-tree/build --parallel "$jobs" "${tree_targets[@]}"
        if [[ "$mode" == all ]]; then
            cmake --build lib/crowdb-tree/build --parallel "$jobs" --target crowdb_rpc_tests
        fi
    fi
fi
if [[ "$mode" == all || "$mode" == --tests-only || "$mode" == --rpc-diskio-only || "$mode" == --configure-only ]]; then
    cmake -S lib/crowdb-rpc -B lib/crowdb-rpc/build -DCMAKE_BUILD_TYPE=Release -DCROWDB_RPC_TEST_UTIL=ON "${cmake_extra[@]}"
    if [[ "$mode" != --configure-only ]]; then
        cmake --build lib/crowdb-rpc/build --parallel "$jobs" "${rpc_targets[@]}"
    fi
    cmake -S app/crowdb-diskio -B app/crowdb-diskio/build -DCMAKE_BUILD_TYPE=Release "${cmake_extra[@]}"
    if [[ "$mode" != --configure-only ]]; then
        cmake --build app/crowdb-diskio/build --parallel "$jobs" "${diskio_targets[@]}"
    fi
fi
