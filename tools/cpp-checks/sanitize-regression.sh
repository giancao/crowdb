#!/usr/bin/env bash
# --- CrowDB sanitize regression (ASan + LSan) ---
# Usage: bash tools/cpp-checks/sanitize-regression.sh
#
# It's expected to have low perf since we enable ASAN + LSAN check.
# This script is a leak/corruption sentinel, not a throughput sentinel.
# Use tools/benchmark/bench-kv-write-regression.sh (release, no ASan) for
# throughput regression tracking.
#
# What this script verifies:
#   1. No heap-use-after-free in the write/read/scan paths (the
#      MetricsRegistry UAF was the original trigger — reaper thread
#      accessing freed counters after MetricsRegistry destruction).
#   2. No leaked RPC Connection objects (crowdb_rpc_conn_destroy + Arc
#      ownership).
#   3. No leaked OutFrame objects stuck in transport send queues
#      (Connection destructor drains pending frames).
#   4. No leaked Rust FFI handler closures (tracked + freed in
#      RpcServer/RpcClient Drop via clear_handlers).
#   5. No leaked in-flight call() user_data (fail_all in stop_reaper
#      drains pending requests on shutdown).
#   6. Zero correctness errors under load.
#   7. No leaks in DiskDB allocate/mix paths (block allocator + KV
#      allocation records).
#   8. No leaks in ChunkDB allocate/mix paths (chunk lifecycle + EC
#      strip placement).
#   9. No leaks in chunkio write path (end-to-end large object write
#      through ChunkDB + DiskIO + EC).
#  10. No leaks in chunkio read path (small + large object read through
#      ChunkDB + DiskIO).
#  11. No leaks in chunkio small-write path (shared write pool + EC).
#  12. No leaked RPC server objects (standalone echo server lifecycle).
#
# Workloads:
#   - prepare: pre-populate keys (so read/scan have data to work with)
#   - write:   put workload (consensus + WAL + storage)
#   - read:    point-get workload (linearizable + minslot)
#   - scan:    range scan workload
#   - diskdb:  block allocate/mix workload (DiskDB allocator)
#   - chunkdb: chunk allocate/mix workload (ChunkDB lifecycle + EC)
#   - chunkio: end-to-end large object write (ChunkDB + DiskIO + EC)
#   - chunkio read: small + large object read (ChunkDB + DiskIO)
#   - chunkio small-write: small object write (shared write pool + EC)
#   - rpc:     raw crowdb-rpc echo (standalone server, no storage)
#
# ASan/LSan configuration:
#   - CROWDB_ASAN=1 passed to cargo build (build.rs adds
#     -fsanitize=address to the C++ libraries via cc::Build). The
#     instrumented binaries have their own target directory
#     (target/sanitize), so the ordinary debug binaries stay as built.
#   - Debug build (not release) — ASan needs debug info for stack traces.
#   - Servers run in containers of a sanitizer image this script builds:
#     the node image (CROWDB_SANITIZER_BASE_IMAGE, by default
#     crowdb-node:dev from `pixi run oci-build`) with the instrumented
#     crowdb-paxos-kv-server, crowdb-diskdb and crowdb-chunkdb in place of
#     its own, their libraries, and the same ASan runtime preloaded.
#     crowdb-diskio has no instrumented build: it is the node image's
#     program under the preloaded runtime, which checks its heap calls
#     and leaks but not its memory accesses.
#   - The client (crowdb-cli) is the instrumented host binary under
#     LD_PRELOAD of the pixi libasan.so. LD_PRELOAD is set only for it,
#     NOT globally — `cargo run` / `pixi` would report their own leaks.
#   - ASAN_OPTIONS: detect_leaks=1 (LSan), abort_on_error=0 (don't abort
#     on first error — let the process exit normally), log_path writes
#     one report file per process.
#
# How a failure is detected (no log reading is needed):
#   - Client: MUST exit 0 with zero errors and nonzero throughput, and
#     leave no report file.
#   - Paxos-KV servers (sanitize-paxos-kv.sh): each container MUST exit 0
#     on SIGTERM and leave no report file.
#   - Storage servers (measurement fixture): a server writes its report
#     into its own directory below the fixture root. Any report file
#     fails the case that ran when it appeared, or the teardown. The
#     fixture MUST stop every server with SIGTERM alone; a server it had
#     to kill never ran its leak check, so that fails the teardown too.
#   - Each failure prints the report, adds a FAIL row to the result
#     table and makes the script exit 1.
#
# Prerequisites:
#   - pixi installed, project dependencies resolved, docker
#   - the node image loaded (`pixi run oci-build`)
set -euo pipefail
cd "$(dirname "$0")/../.."
unset CROWDB_ASAN
export CROWDB_SANITIZER_BASE_IMAGE="${CROWDB_SANITIZER_BASE_IMAGE:-crowdb-node:dev}"
if [[ "${1:-}" == --paxos-kv-only ]]; then
    exec pixi run bash tools/cpp-checks/sanitize-paxos-kv.sh
fi
if ! docker image inspect "$CROWDB_SANITIZER_BASE_IMAGE" >/dev/null 2>&1; then
    echo "ERROR: node image $CROWDB_SANITIZER_BASE_IMAGE is not loaded; build it with: pixi run oci-build" >&2
    exit 2
fi

RUNTIME_ROOT="${CROWDB_RUNTIME_ROOT:-${PIXI_PROJECT_ROOT:-$(pwd)}/.crowdb-runtime}"
RUNTIME_DIR="$RUNTIME_ROOT/artifacts/sanitize-regression-$(date +%Y%m%d-%H%M%S)-$$"
mkdir -p "$RUNTIME_DIR"
RESULTS_FILE="$RUNTIME_DIR/sanitize-regression.tsv"
DURATION=5
GATE_FAILED=0
ASAN_SETTINGS="detect_leaks=1:abort_on_error=0"

SANITIZE_TARGET="${CROWDB_SANITIZE_TARGET_DIR:-$PWD/target/sanitize}"
BUILD_DIR="$SANITIZE_TARGET/debug"
CROWDB_CLI="$BUILD_DIR/crowdb-cli"
LIBASAN="$(pixi run python -c 'import os; print(os.path.join(os.environ["CONDA_PREFIX"], "lib/libasan.so"))')"

cleanup_sanitize() {
    local status=$? descriptor
    trap - EXIT
    for descriptor in "$RUNTIME_DIR"/*.fixture.json; do
        [ -f "$descriptor" ] || continue
        pixi run python tools/benchmark/fixture.py --state "${descriptor%.fixture.json}.toml" stop || status=1
    done
    exit "$status"
}
trap cleanup_sanitize EXIT

# --- Phase 1: Build with ASan + LSan enabled ---
echo "=== building with CROWDB_ASAN=1 (debug) into $SANITIZE_TARGET ==="
CARGO_TARGET_DIR="$SANITIZE_TARGET" CROWDB_ASAN=1 pixi run cargo build --locked \
    -p crowdb-cli -p crowdb-rpc-test -p crowdb-paxos-kv-server -p crowdb-diskdb -p crowdb-chunkdb
# The fixture only starts containers and prepares Group 0; it is not instrumented.
pixi run cargo build --locked --release -p crowdb-console-shared --example regression-fixture --features test-util
RPC_ASAN_BUILD="$RUNTIME_DIR/rpc-server-build"
pixi run cmake -S lib/crowdb-rpc -B "$RPC_ASAN_BUILD" -DCMAKE_BUILD_TYPE=Debug -DCROWDB_RPC_SANITIZER=address
pixi run cmake --build "$RPC_ASAN_BUILD" -j 4 --target crowdb-rpc-fb-server

if [ ! -x "$CROWDB_CLI" ]; then
    echo "ERROR: $CROWDB_CLI not found after build."
    exit 1
fi
if [ ! -f "$LIBASAN" ]; then
    echo "ERROR: libasan.so not found at $LIBASAN"
    echo "Run: pixi install"
    exit 1
fi

echo "=== building the sanitizer image on $CROWDB_SANITIZER_BASE_IMAGE ==="
pixi run python tools/cpp-checks/sanitize-image.py --base-image "$CROWDB_SANITIZER_BASE_IMAGE" \
    --binary "$BUILD_DIR/crowdb-paxos-kv-server" --binary "$BUILD_DIR/crowdb-diskdb" \
    --binary "$BUILD_DIR/crowdb-chunkdb" --output "$RUNTIME_DIR/image"
SANITIZER_IMAGE=$(cat "$RUNTIME_DIR/image/image-id")

# ASan is applied to the measured client and servers, never to Python or Pixi.
asan_client() {
    local log_prefix="$1" state="$2"; shift 2
    local endpoint
    endpoint=$(pixi run python tools/benchmark/fixture.py --state "$state" target)
    CROWDB_RUNTIME_ROOT="$(dirname "$state")/client-runtime" pixi run env -u CROWDB_CLUSTER \
        ASAN_OPTIONS="$ASAN_SETTINGS:log_path=${log_prefix}" \
        LD_PRELOAD="$LIBASAN" "$CROWDB_CLI" --management-endpoint "$endpoint" "$@"
}

# The fixture hands ASAN_OPTIONS to each container. The report path is
# relative, so a server writes into its own directory below the fixture root.
asan_fixture() {
    local state="$1"; shift
    CROWDB_REGRESSION_IMAGE="$SANITIZER_IMAGE" \
    CROWDB_FIXTURE_ASAN_OPTIONS="$ASAN_SETTINGS:log_path=asan-report" \
        pixi run python tools/benchmark/fixture.py --state "$state" --owner-pid "$$" setup -- "$@"
}

# report_files <label> <file...>
# Prints every existing report. Returns 1 if there is one.
report_files() {
    local label="$1" found=0 report; shift
    for report in "$@"; do
        [ -f "$report" ] || continue
        found=1
        echo "    [$label] sanitizer report $report: $(grep "SUMMARY:" "$report" 2>/dev/null || echo "(no summary)")"
        cat "$report"
    done
    [ "$found" -eq 0 ] || return 1
    echo "    [$label] no sanitizer report — clean"
}

# service_reports <label> <fixture-root>
# A report is checked once: it is moved out of the server's directory.
service_reports() {
    local label="$1" root="$2" reports=() report index=0
    while IFS= read -r -d '' report; do
        index=$((index + 1))
        mkdir -p "$RUNTIME_DIR/service-reports"
        mv "$report" "$RUNTIME_DIR/service-reports/${label}-${index}-$(basename "$(dirname "$report")")-$(basename "$report")"
        reports+=("$RUNTIME_DIR/service-reports/${label}-${index}-$(basename "$(dirname "$report")")-$(basename "$report")")
    done < <(find "$root/services" -type f -name 'asan-report.*' -print0)
    report_files "$label servers" "${reports[@]}"
}

# bench_status <current_status> <exit_code> <errors> <ops_per_second>
# Preserves an earlier leak failure, then applies workload correctness checks.
bench_status() {
    local status="$1" rc="$2" errors="$3" ops_s="$4"
    if [ "$status" = "PASS" ] && [ "$rc" -ne 0 ]; then
        status="FAIL(exit=$rc)"
    fi
    if [ "$status" = "PASS" ] && [[ ! "$errors" =~ ^[0-9]+$ ]]; then
        status="FAIL(invalid-errors)"
    fi
    if [ "$status" = "PASS" ] && [ "$errors" -ne 0 ]; then
        status="FAIL(errors=$errors)"
    fi
    if [ "$status" = "PASS" ] && [[ ! "$ops_s" =~ ^[0-9]+([.][0-9]+)?$ ]]; then
        status="FAIL(invalid-operations)"
    fi
    if [ "$status" = "PASS" ] && awk -v value="$ops_s" 'BEGIN { exit !(value <= 0) }'; then
        status="FAIL(no-operations)"
    fi
    printf '%s' "$status"
}

# deploy_combined_cluster <name> [dummy-disk-type]
# Deploy a full-stack cluster (KV + DiskDB + ChunkDB + DiskIO) for
# chunkdb/diskdb/chunkio sanitize testing. Uses mem-block backends and
# small capacity to keep memory bounded under ASan.
deploy_combined_cluster() {
    local name="$1"
    STATE="${RUNTIME_DIR}/sanitize-reg-${name}.toml"
    echo "=== deploying combined cluster '$name' ==="
    asan_fixture "$STATE" --kind combined \
        --kv-backend mem-block --wal-backend mem-block \
        --metrics-interval 1 --event-write \
        --data-groups 1,2,3 --disk-groups-per-node 1 --disks-per-group 4 \
        --disk-capacity-bytes 4294967296 --disk-zone-size-bytes 1073741824 \
        --disk-unit-size-bytes 1048576 --chunkdb-instances 3 \
        --diskio-dummy-disk-type "${2:-null}" 2>&1
    FIXTURE_ROOT=$(pixi run python tools/benchmark/fixture.py --state "$STATE" root)
}

# teardown_cluster <name>
# Stop the cluster — each server gets SIGTERM → graceful shutdown → LSan
# leak check as it exits. A server that had to be killed ran no leak check.
teardown_cluster() {
    local name="$1" status=PASS
    if ! pixi run python tools/benchmark/fixture.py --state "$STATE" stop; then
        status="FAIL(stop)"
    fi
    if ! pixi run python - "$STATE" <<'PY'
import json
import sys
import tomllib
from pathlib import Path
state = Path(sys.argv[1])
names = {server.get("pid"): server["id"] for server in tomllib.loads(state.read_text())["server"]}
stopped = json.loads(state.with_suffix(".fixture-stopped.json").read_text())
killed = stopped.get("killed")
if killed != []:
    raise SystemExit("servers did not exit on SIGTERM and were killed: "
                     + ", ".join(str(names.get(pid, pid)) for pid in killed or ["unknown"]))
PY
    then
        status="FAIL(killed)"
    fi
    if ! service_reports "teardown-$name" "$FIXTURE_ROOT"; then
        status="FAIL(leaks)"
    fi
    echo "    teardown=$status"
    echo -e "teardown_$name\t-\t-\t$status" >> "$RESULTS_FILE"
}

# run_case <label> <result-line-prefix> <throughput-field> <crowdb-cli arguments...>
# Runs one workload of the instrumented client against the current cluster.
run_case() {
    local label="$1" prefix="$2" field="$3"; shift 3
    echo ">>> $label ..."
    local log_prefix="${RUNTIME_DIR}/asan-sanitize-${label}"
    local output rc=0
    output=$(asan_client "$log_prefix" "$STATE" "$@" 2>&1) || { rc=$?; echo "$output" >&2; }
    local line ops_s=0 errors=0
    line=$(echo "$output" | sed -n "/^${prefix}/p" | tail -n 1)
    if [ -n "$line" ]; then
        ops_s=$(echo "$line" | grep -oP "${field}=\K[0-9.]+" || echo 0)
        errors=$(echo "$line" | grep -oP 'errors=\K[0-9]+' || echo 0)
    fi
    local leak_status="PASS"
    if ! report_files "$label client" "${log_prefix}."*; then
        leak_status="FAIL(leaks)"
    fi
    if ! service_reports "$label" "$FIXTURE_ROOT"; then
        leak_status="FAIL(server-report)"
    fi
    leak_status=$(bench_status "$leak_status" "$rc" "$errors" "$ops_s")
    echo "    ops/s=$ops_s err=$errors leak_check=$leak_status"
    echo -e "$label\t$ops_s\t$errors\t$leak_status" >> "$RESULTS_FILE"
}

run_diskdb_bench() {
    local workload="$1" concurrency="$2" label="$3"
    run_case "$label" "diskdb bench " ops_per_sec \
        bench diskdb "$workload" --duration-secs "$DURATION" \
        --concurrency "$concurrency" --unit-count 1 --blocks-per-request 1 \
        --seed 1 --metrics-interval 1
}

run_chunkdb_bench() {
    local workload="$1" concurrency="$2" label="$3"
    run_case "$label" "chunkdb bench " ops_per_sec \
        bench chunkdb "$workload" --duration-secs "$DURATION" \
        --concurrency "$concurrency" --strip-count 1 --strip-type ec \
        --data-num 8 --code-num 4 --write-granularity-kb 1024 \
        --seed 1 --metrics-interval 1
}

# Small objects (1 MiB) and a short duration keep memory bounded.
run_chunkio_bench() {
    local concurrency="$1" label="$2"
    run_case "$label" "chunkio write:" objects_s \
        bench chunkio write --duration-secs "$DURATION" \
        --object-size 1048576 --concurrency "$concurrency" \
        --data-num 8 --code-num 4 --block-size 1048576 \
        --chunk-size 16777216 --seed 1 --prefetch-chunks 2 \
        --prefetch-strips-per-chunk 1 --metrics-interval 1
}

# The read bench has a built-in prepare phase (writes dataset objects before timing).
run_chunkio_read_bench() {
    local concurrency="$1" label="$2" verb="$3"
    run_case "$label" "chunkio ${verb}:" reads_s \
        bench chunkio "$verb" --duration-secs "$DURATION" \
        --concurrency "$concurrency" --dataset-objects 4 \
        --data-num 8 --code-num 4 --metrics-interval 1
}

run_chunkio_small_write_bench() {
    local concurrency="$1" label="$2"
    run_case "$label" "chunkio write-small:" objects_s \
        bench chunkio write-small --duration-secs "$DURATION" \
        --object-size 1024 --concurrency "$concurrency" \
        --seed 1 --metrics-interval 1
}

# run_rpc_bench <threads> <conn> <label>
# Runs an RPC echo bench under ASan and checks for leaks.
run_rpc_bench() {
    local threads="$1" conn="$2" label="$3"
    echo ">>> $label ..."
    local log_prefix="${RUNTIME_DIR}/asan-sanitize-${label}"
    local output rc=0
    if output=$(pixi run python tools/rpc-test/run.py \
        --client "$BUILD_DIR/crowdb-rpc-test" --server "$RPC_ASAN_BUILD/crowdb-rpc-fb-server" --log-dir "$RUNTIME_DIR/rpc-$label" \
        --asan-runtime "$LIBASAN" --asan-log-prefix "$log_prefix" \
        --duration-secs "$DURATION" --loader-num "$threads" --connections "$conn" \
        --value-size 128 --io-engines 1 --io-workers 1 --mode coroutine --metrics-interval 1); then
        rc=0
    else
        rc=$?
        echo "$output" >&2
    fi
    # The client prints its report as one JSON line.
    local json; json=$(echo "$output" | grep '^{' | tail -n 1 || true)
    local ops_s=0 errors=0
    if [ -n "$json" ]; then
        ops_s=$(echo "$json" | jq -r '.rpc_tps // 0' | awk '{printf "%.0f", $1}')
        errors=$(echo "$json" | jq -r '.errors_total // 0')
    fi
    local leak_status="PASS"
    if ! report_files "$label" "${log_prefix}-client."* "${log_prefix}-server."*; then
        leak_status="FAIL(leaks)"
    fi
    leak_status=$(bench_status "$leak_status" "$rc" "$errors" "$ops_s")
    echo "    ops/s=$ops_s err=$errors leak_check=$leak_status"
    echo -e "$label\t$ops_s\t$errors\t$leak_status" >> "$RESULTS_FILE"
}

# --- ASan sanitize regression reference results ---
#
# Reference results (2026-09-02, AMD Ryzen 9 5950X, 16c/32t, x86_64, Linux):
#   Debug build with CROWDB_ASAN=1, mem-block backend, 5s duration,
#   128B values, 1K keyspace, 3-node cluster. ASan/LSan enabled.
#   Servers were native processes then; rerun for containers.
#   Performance is ~50-100x slower than release (expected — ASan adds
#   per-access shadow checks + leak scan at exit).
#
#   workload           ops/s    err  leaks
#   prepare_500keys    —        0    none
#   write_1t_1c        ~4,800   0    none
#   write_16t_2c       ~4,900   0    none
#   write_64t_4c       ~5,000   0    none
#   read_1t_1c_lin     ~5,000   0    none
#   read_16t_2c_lin    ~5,000   0    none
#   read_32t_32c_lin   ~5,000   0    none
#   read_1t_1c_minslot ~5,000   0    none
#   scan_1t_1c         ~5,000   0    none
#   scan_16t_2c        ~5,000   0    none
#   scan_32t_32c       ~5,000   0    none
#   diskdb_alloc_1t    ~3,000   0    none
#   diskdb_mix_4t      ~3,000   0    none
#   chunkdb_alloc_1t   ~800     0    none
#   chunkdb_mix_4t     ~800     0    none
#   chunkio_1t         ~5       0    none
#   chunkio_4t         ~10      0    none
#   chunkio_read_small_1t  ~500  0    none
#   chunkio_read_small_4t ~500   0    none
#   chunkio_read_large_1t ~10    0    none
#   chunkio_small_write_1t ~500  0    none
#   chunkio_small_write_4t ~500  0    none
#   rpc_1t_1c          ~30,000  0    none
#   rpc_64t_4c         ~400,000 0    none
#
# Leak status: all processes (client, server, destroy) report zero leaks
# (historical baseline; rerun after changing fixture ownership).
#
# What changed to get here (2026-09-02):
#   - MetricsRegistry: heap-allocated + std::atexit for clean thread
#     shutdown (fixes UAF: reaper thread accessing freed counters).
#   - crowdb_rpc_conn_destroy: C API to free connection wrappers.
#   - Connection: Arc<ConnectionInner> with owned flag + destructor that
#     drains pending OutFrame objects from send/overflow queues.
#   - RpcServer/RpcClient: handler_ptrs tracking + clear_handlers in
#     stop/Drop (breaks Arc reference cycle from handler closures).
#   - RpcClient::stop_reaper: fail_all(nullptr, ConnectionClosed) to
#     drain in-flight call() user_data allocations.

echo -e "label\tops_s\terrors\tleak_check" > "$RESULTS_FILE"

# --- Phase 2a: Paxos-KV containers (same write/read/scan matrix) ---
# The diagnostic fixture owns containers; product bench only injects load.
if ! CARGO_TARGET_DIR="$SANITIZE_TARGET" CROWDB_SANITIZER_IMAGE="$SANITIZER_IMAGE" \
    KV_BENCH_LOG_ROOT="$RUNTIME_DIR/paxos-kv" pixi run bash tools/cpp-checks/sanitize-paxos-kv.sh --built; then
    GATE_FAILED=1
    echo -e "paxos_kv\t-\t-\tFAIL" >> "$RESULTS_FILE"
else
    echo -e "paxos_kv\t-\t-\tPASS" >> "$RESULTS_FILE"
fi

# --- Phase 2b: Combined cluster (diskdb + chunkdb + chunkio) ---

deploy_combined_cluster "combined"

# DiskDB: block allocator workload.
echo "=== diskdb ==="
run_diskdb_bench allocate 1 "diskdb_alloc_1t"
run_diskdb_bench mix 4 "diskdb_mix_4t"

# ChunkDB: chunk lifecycle + EC placement workload.
echo "=== chunkdb ==="
run_chunkdb_bench allocate 1 "chunkdb_alloc_1t"
run_chunkdb_bench mix 4 "chunkdb_mix_4t"

# ChunkIO: end-to-end large object write through ChunkDB + DiskIO + EC.
echo "=== chunkio ==="
run_chunkio_bench 1 "chunkio_1t"
run_chunkio_bench 4 "chunkio_4t"

# ChunkIO read: read-small and read-large through ChunkDB + DiskIO.
# Read verification requires retained bytes. Keep its memory-backed disks
# separate from the large NullDisk write measurements.
teardown_cluster "combined"
deploy_combined_cluster "read" mem
echo "=== chunkio read ==="
run_chunkio_read_bench 1 "chunkio_read_small_1t" read-small
run_chunkio_read_bench 4 "chunkio_read_small_4t" read-small
run_chunkio_read_bench 1 "chunkio_read_large_1t" read-large

# ChunkIO small-write: small object write through the shared write pool.
echo "=== chunkio small-write ==="
run_chunkio_small_write_bench 1 "chunkio_small_write_1t"
run_chunkio_small_write_bench 4 "chunkio_small_write_4t"

# Teardown: stop the cluster, check every server's shutdown.
teardown_cluster "read"

# --- Phase 2c: RPC echo (standalone server) ---

# RPC echo: raw crowdb-rpc echo throughput under ASan.
echo "=== rpc ==="
run_rpc_bench 1 1 "rpc_1t_1c"
run_rpc_bench 64 4 "rpc_64t_4c"

echo "=== DONE ==="
echo "Results in $RESULTS_FILE"
column -t -s$'\t' "$RESULTS_FILE"
trap - EXIT

# Final summary: check for any FAIL in the results.
if [ "$GATE_FAILED" -ne 0 ] || grep -q "FAIL" "$RESULTS_FILE"; then
    echo ""
    echo "!!! SANITIZE REGRESSION DETECTED — see FAIL rows above !!!"
    exit 1
else
    echo ""
    echo "All sub-tests passed (no leaks, no errors)."
    exit 0
fi
