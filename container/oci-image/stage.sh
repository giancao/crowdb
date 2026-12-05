#!/bin/bash
# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
set -euo pipefail
[[ $(uname -sm) == "Linux x86_64" ]] || { echo "Linux amd64 build host required; macOS VM backend is reserved" >&2; exit 1; }
cd "$(git rev-parse --show-toplevel)"
python tools/ports/generate.py --check
source_tree=$(python container/oci-image/source_tree.py)
case "${CROWDB_KEEP_DEBUG_INFO:-0}" in
    0) cmake_debug_args=() ;;
    1)
        export CARGO_PROFILE_RELEASE_DEBUG=2
        cmake_debug_args=(-DCMAKE_CXX_FLAGS_RELEASE='-O3 -DNDEBUG -g')
        ;;
    *) echo 'CROWDB_KEEP_DEBUG_INFO must be 0 or 1' >&2; exit 1 ;;
esac
# Build on the host, reusing the existing Cargo, CMake and npm artifacts.
cargo build --locked --release --features crowdb-paxos-kv-client/ffi \
    -p crowdb-paxos-kv-client -p crowdb-monitor -p crowdb-paxos-kv-server -p crowdb-diskdb \
    -p crowdb-chunkdb -p crowdb-chunk-kv-server \
    -p crowdb-access-server -p crowdb-web
diskio_build=app/crowdb-diskio/build/oci
cmake -S app/crowdb-diskio -B "$diskio_build" -DCMAKE_BUILD_TYPE=Release \
    -DCROWDB_USE_PREBUILT_PAXOS_KV_CLIENT=ON "${cmake_debug_args[@]}"
cmake --build "$diskio_build" --parallel "$(getconf _NPROCESSORS_ONLN)" --target crowdb-diskio
(cd app/crowdb-web/ui && npm ci --prefer-offline && npm run build)
if [[ $(python container/oci-image/source_tree.py) != "$source_tree" ]]; then
    echo 'Source tree changed while building; rebuild the shared OCI image' >&2
    exit 1
fi

# Docker receives only the assembled runtime, never the source tree or data.
staging=$(mktemp -d "$PWD/target/container-runtime.XXXXXX")
trap 'rm -rf "$staging"' EXIT
bash container/oci-image/collect-libs.sh "$staging" "$PWD/$diskio_build/crowdb-diskio"
cp -a app/crowdb-web/ui/dist "$staging/ui"
cp container/oci-image/Dockerfile "$staging/"
cp container/oci-image/node-profile.toml "$staging/profile.toml"
cp container/oci-image/entrypoint.sh "$staging/"
git rev-parse HEAD > "$staging/SOURCE_REVISION"
printf '%s\n' "$source_tree" > "$staging/SOURCE_TREE"
cp VERSION "$staging/VERSION"
rm -rf target/container-runtime
mv "$staging" target/container-runtime
trap - EXIT
