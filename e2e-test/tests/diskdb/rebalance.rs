// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Three-node OCI acceptance for intra-disk-group rebalance convergence.
//!
//! Writes ten 8 MiB mirrored chunks onto one 128 MiB file disk per node
//! (62.5% used on disk-group 1, above twice the 20% threshold), adds an empty
//! 128 MiB file disk to disk-group 1 through `crowdb-cli cluster disk add --file`,
//! and lets `DiskDB`'s own timer drive relocations to `SourceFreed` until
//! spread drops below 20% without overshoot and stops.

use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use crowdb_chunkdb::conversion::io::ConversionDiskIo;
use crowdb_chunkdb_client::{ChunkdbClient, ChunkdbRpcTransport};
use crowdb_diskdb_client::{DiskdbClient, DiskdbRpcTransport};
use crowdb_paxos_kv_client::{
    ChunkHashSlotMapClient, HardwareClient, RangeBindingClient, ReadMode, ServiceRegistryClient,
};
use crowdb_protocol::chunkdb::rpc::{
    AllocateChunkRequest, Chunk, ChunkState, ChunkType, QueryChunkRequest, SealChunkRequest, Strip, StripType,
};
use crowdb_protocol::common::{ChunkId, DiskId};
use crowdb_protocol::diskdb::rpc::{DiskInfo, RelocationJournalPhase, RelocationJournalValue};
use crowdb_protocol::key::RelocationJournalKey;
use crowdb_protocol::port::ports::DISKDB_HTTP_BASE;
use reqwest::Method;
use serde_json::{json, Value};

use crate::console::native_context::TestNativeContext;

const TARGET_GROUP: u64 = 1;
const TARGET_STORE_ID: u64 = 1;
const TARGET_GROUP_ID: u64 = 1;
const DISK_CAPACITY_BYTES: u64 = 128 * 1024 * 1024;
const CHUNK_COUNT: u64 = 10;
const STRIP_KIB: u32 = 8 * 1024;
const THRESHOLD_PCT: u64 = 20;
const UTILIZATION_SCALE: u128 = 1_000_000_000_000;

fn payload(index: u64) -> Bytes {
    let len = STRIP_KIB as usize * 1024;
    (0..len)
        .map(|offset| u8::try_from((offset / 4096 + usize::try_from(index).unwrap() * 13) % 251).unwrap())
        .collect::<Vec<_>>()
        .into()
}

fn mirror_segments(chunk: &Chunk) -> Vec<crowdb_protocol::diskdb::rpc::Segment> {
    let Some(Strip::MirrorStrip(mirror)) = &chunk.strips[0].strip else {
        panic!("expected a mirror strip: {chunk:?}");
    };
    mirror.segments.clone()
}

fn utilization_spread(disks: &[DiskInfo]) -> u128 {
    assert!(disks.len() >= 2, "expected at least two disks: {disks:?}");
    let (min, max) = disks.iter().fold((u128::MAX, 0_u128), |(min, max), disk| {
        assert!(disk.capacity_bytes > 0, "disk has zero capacity: {disk:?}");
        let used = u128::from(disk.busy_bytes) * UTILIZATION_SCALE / u128::from(disk.capacity_bytes);
        (min.min(used), max.max(used))
    });
    max - min
}

fn threshold_spread(pct: u64) -> u128 {
    u128::from(pct) * UTILIZATION_SCALE / 100
}

async fn ready(context: &TestNativeContext, node: usize, port: u16, path: &str) {
    let endpoint = format!("http://{}:{port}{path}", context.addresses[node - 1]);
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if context
                .http
                .get(&endpoint)
                .timeout(Duration::from_secs(2))
                .send()
                .await
                .is_ok_and(|response| response.status().is_success())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|error| panic!("service at {endpoint} did not become ready: {error}"));
}

async fn deploy(context: &TestNativeContext, node: usize, kind: &str, http: Option<u16>, rpc: Option<u16>) {
    let mut body = context
        .api(
            Method::GET,
            &format!("/api/deployment-defaults?node_id={node}"),
            Value::Null,
            200,
        )
        .await[kind]
        .clone();
    body["kind"] = json!(kind);
    body["instance_id"] = json!(node.to_string());
    body["local_deployment"] = json!(false);
    if let Some(port) = http {
        body["http_port"] = json!(port);
    }
    if let Some(port) = rpc {
        body["rpc_port"] = json!(port);
    }
    if kind == "diskio" {
        body["disk_group_id"] = json!(node);
    }
    context
        .api(
            Method::POST,
            &format!("/api/nodes/{node}/services/deploy"),
            body,
            201,
        )
        .await;
}

async fn wait_disk_file_phase(context: &TestNativeContext, node: usize, operation: &str, expected: &[&str]) {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let state = context
                .api(
                    Method::GET,
                    &format!("/api/nodes/{node}/disk-files/{operation}"),
                    Value::Null,
                    200,
                )
                .await;
            let phase = state["phase"].as_str().unwrap_or("missing");
            if expected.contains(&phase) {
                return;
            }
            assert!(
                phase != "failed" && phase != "unknown",
                "file admission on node {node} failed: {state}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("disk file {operation} on node {node} did not reach {expected:?}"));
}

/// Start `DiskDB` on nodes 1..=3 with one owned disk-group per node.
async fn start_diskdb(context: &TestNativeContext) {
    context
        .api(
            Method::POST,
            "/api/stores",
            json!({"store_id":1,"nodes":[1,2,3]}),
            201,
        )
        .await;
    for (store, group, replica) in [(1, 1, 10), (0, 2, 20)] {
        context
            .api(
                Method::POST,
                &format!("/api/stores/{store}/groups"),
                json!({"group_id":group,"replica_id":replica,"nodes":[1,2,3]}),
                201,
            )
            .await;
    }
    // Create disk-group 1 before deploying DiskDB instances one by one so each
    // DiskDB owns its own node's group without ownership churn.
    context
        .api(
            Method::POST,
            "/api/nodes/1/disk-groups",
            json!({"id":1,"store_id":TARGET_STORE_ID,"group_id":TARGET_GROUP_ID,"name":"storage"}),
            201,
        )
        .await;
    let registry = ServiceRegistryClient::from_shared(context.kv.clone());
    for node in 1..=3 {
        context
            .api(
                Method::POST,
                &format!("/api/nodes/{node}/diskdb/deploy"),
                json!({"rpc_port":7100}),
                201,
            )
            .await;
        let endpoint = format!("{}:7100", context.addresses[node - 1]);
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if registry
                    .read_all_diskdb_instances()
                    .await
                    .unwrap()
                    .iter()
                    .any(|(_, value)| value.rpc_endpoint == endpoint)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("DiskDB registered");
    }
    for node in 2..=3_u64 {
        context
            .api(
                Method::POST,
                &format!("/api/nodes/{node}/disk-groups"),
                json!({"id":node,"store_id":0,"group_id":2,"name":"storage"}),
                201,
            )
            .await;
    }
    for node in 1..=3 {
        ready(context, node, DISKDB_HTTP_BASE, "/ready").await;
    }
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let instances = registry.read_all_diskdb_instances().await.unwrap();
            let own_groups = context.addresses.iter().zip(1_u64..).all(|(address, group)| {
                instances.iter().any(|(_, value)| {
                    value.rpc_endpoint == format!("{address}:7100")
                        && value
                            .extra
                            .as_ref()
                            .and_then(|extra| extra.diskdb.as_ref())
                            .is_some_and(|extra| extra.owned_dg_ids == [group])
                })
            });
            if own_groups {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("each DiskDB claimed its node's disk-group");
}

/// Start `DiskDB`, one 128 MiB managed file disk per node, `DiskIO` and `ChunkDB`.
async fn start_cluster(context: &TestNativeContext) {
    start_diskdb(context).await;

    // Admit one 128 MiB managed file disk per node, then start DiskIO to activate them.
    let mut operations = Vec::new();
    for node in 1..=3 {
        let operation = uuid::Uuid::new_v4().to_string();
        context
            .api(
                Method::POST,
                &format!("/api/nodes/{node}/disk-files"),
                json!({
                    "operation_id": operation,
                    "disk_group_id": node,
                    "capacity_bytes": DISK_CAPACITY_BYTES,
                    "sparse": true,
                }),
                202,
            )
            .await;
        wait_disk_file_phase(context, node, &operation, &["waiting-for-diskio", "registered"]).await;
        operations.push((node, operation));
    }
    for node in 1..=3 {
        deploy(context, node, "diskio", None, Some(7200)).await;
    }
    for (node, operation) in &operations {
        wait_disk_file_phase(context, *node, operation, &["registered"]).await;
    }
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let ready_diskdb =
                crowdb_console_shared::deployment::services::diskdb_storage_ready(context.kv.clone())
                    .await
                    .is_ok();
            let ready_storage = context
                .api(Method::GET, "/api/chunk-storage-readiness", Value::Null, 200)
                .await["ready"]
                == true;
            if ready_diskdb && ready_storage {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("DiskDB and DiskIO storage readiness");

    for node in 1..=3 {
        deploy(context, node, "chunkdb", Some(7300), Some(7301)).await;
        ready(context, node, 7300, "/ready").await;
    }
    let slots = ChunkHashSlotMapClient::new(context.kv.clone());
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if slots.read_service().await.is_ok() && slots.read_storage().await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("ChunkDB hash slot maps published");
}

async fn query_group_disks(diskdb: &DiskdbClient) -> Vec<DiskInfo> {
    let stats = diskdb.query_disk_group(TARGET_GROUP).await.unwrap();
    assert_eq!(stats.disk_groups.len(), 1, "{stats:?}");
    stats.disk_groups[0].disks.clone()
}

async fn seed_chunks(
    chunkdb: &ChunkdbClient,
    io: &ConversionDiskIo,
    diskdb: &DiskdbClient,
) -> (Vec<(ChunkId, Bytes)>, DiskId) {
    let mut written = Vec::with_capacity(usize::try_from(CHUNK_COUNT).unwrap());
    for index in 0..CHUNK_COUNT {
        let chunk = chunkdb
            .allocate_chunk(AllocateChunkRequest {
                write_granularity: STRIP_KIB,
                strip_count: 1,
                strip_type: StripType::Mirror as i32,
                copy_count: 3,
                chunk_type: ChunkType::S3Dedicated as i32,
                ..Default::default()
            })
            .await
            .unwrap()
            .chunk
            .unwrap();
        let data = payload(index);
        let unit = u64::from(chunk.strips[0].unit_kb) * 1024;
        for segment in mirror_segments(&chunk) {
            io.write_segment(&segment, unit, data.clone()).await.unwrap();
            io.fsync_segment(&segment).await.unwrap();
        }
        let sealed = chunkdb
            .seal_chunk(SealChunkRequest {
                chunk_id: chunk.id,
                seal_bytes: u64::from(chunk.capacity) * 1024,
            })
            .await
            .unwrap()
            .chunk
            .unwrap();
        assert_eq!(sealed.state, ChunkState::Sealed as i32);
        written.push((sealed.id.unwrap(), data));
    }
    let disks = query_group_disks(diskdb).await;
    assert_eq!(disks.len(), 1, "expected one initial disk in group 1: {disks:?}");
    let expected_busy = CHUNK_COUNT * u64::from(STRIP_KIB) * 1024;
    assert_eq!(disks[0].capacity_bytes, DISK_CAPACITY_BYTES, "{disks:?}");
    assert_eq!(disks[0].busy_bytes, expected_busy, "{disks:?}");
    (written, disks[0].disk_id.unwrap())
}

/// Add one empty 128 MiB file disk to disk-group 1 through `crowdb-cli`.
async fn add_empty_disk_via_cli(
    context: &TestNativeContext,
    diskdb: &DiskdbClient,
    original_disk: DiskId,
) -> DiskId {
    let cli = std::env::var_os("CROWDB_E2E_CLI_BIN").expect("CROWDB_E2E_CLI_BIN must be bundled");
    let artifacts = PathBuf::from(std::env::var_os("CROWDB_E2E_ARTIFACTS").unwrap());
    let password = artifacts.join("rebalance-ssh-password");
    std::fs::write(&password, "crowdb\n").unwrap();
    std::fs::set_permissions(&password, std::fs::Permissions::from_mode(0o600)).unwrap();
    let output = Command::new(cli)
        .env("CROWDB_RUNTIME_ROOT", artifacts.join("rebalance-cli-runtime"))
        .env_remove("CROWDB_CLUSTER")
        .args([
            "--management-endpoint",
            &context.base,
            "--ssh-known-hosts",
            artifacts.join("rebalance-known-hosts").to_str().unwrap(),
            "cluster",
            "disk",
            "add",
            "--node",
            "1",
            "--group",
            "1",
            "--file",
            "--capacity",
            &DISK_CAPACITY_BYTES.to_string(),
            "--sparse",
            "--wait",
            "120",
            "--password-file",
            password.to_str().unwrap(),
        ])
        .output()
        .expect("run crowdb-cli cluster disk add --file");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success() && stdout.trim_end().ends_with(": registered"),
        "crowdb-cli disk add failed: status={:?}\nstdout={stdout}\nstderr={stderr}",
        output.status.code()
    );

    let new_disk = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let disks = query_group_disks(diskdb).await;
            if disks.len() == 2
                && disks
                    .iter()
                    .all(|disk| disk.capacity_bytes == DISK_CAPACITY_BYTES)
            {
                let added = disks
                    .iter()
                    .find(|disk| disk.disk_id != Some(original_disk))
                    .unwrap()
                    .disk_id
                    .unwrap();
                return added;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("DiskDB observed the added empty disk");
    new_disk
}

async fn list_group_journals(context: &TestNativeContext) -> Vec<RelocationJournalValue> {
    let prefix = RelocationJournalKey::prefix_all();
    let scan = context
        .kv
        .scan(
            TARGET_STORE_ID,
            TARGET_GROUP_ID,
            &prefix,
            &[],
            &[],
            256,
            ReadMode::Linearizable,
            None,
            false,
            None,
        )
        .await
        .unwrap();
    scan.items
        .into_iter()
        .map(|(_, value)| bincode::deserialize::<RelocationJournalValue>(&value).unwrap())
        .filter(|journal| journal.target_disk_group_id == TARGET_GROUP)
        .collect()
}

async fn wait_convergence(context: &TestNativeContext, diskdb: &DiskdbClient) -> usize {
    let threshold = threshold_spread(THRESHOLD_PCT);
    let initial_disks = query_group_disks(diskdb).await;
    let initial_spread = utilization_spread(&initial_disks);
    assert!(
        initial_spread >= threshold,
        "expected skewed initial layout before convergence: spread={initial_spread}, disks={initial_disks:?}"
    );

    let deadline = Instant::now() + Duration::from_secs(120);
    let mut saw_progress = false;
    loop {
        let journals = list_group_journals(context).await;
        let mut active = 0usize;
        let mut freed = 0usize;
        for journal in &journals {
            match RelocationJournalPhase::try_from(journal.phase) {
                Ok(RelocationJournalPhase::SourceFreed) => freed += 1,
                Ok(RelocationJournalPhase::Discarded) => {
                    panic!("unexpected discarded relocation journal: {journal:?}");
                }
                _ => active += 1,
            }
        }
        assert!(
            active <= 1,
            "at most one active relocation per disk-group: {journals:?}"
        );
        if active == 1 {
            saw_progress = true;
        }
        let disks = query_group_disks(diskdb).await;
        let spread = utilization_spread(&disks);
        if active == 0 && freed >= 4 && spread < threshold {
            eprintln!(
                "[PHASE] container rebalance converged: {freed} SourceFreed journals, spread {initial_spread} -> {spread} (saw_active={saw_progress})"
            );
            return freed;
        }
        assert!(
            Instant::now() < deadline,
            "rebalance did not converge: freed={freed}, active={active}, spread={spread}, disks={disks:?}, journals={journals:?}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn verify_web_usage_and_data(
    context: &TestNativeContext,
    chunkdb: &ChunkdbClient,
    io: &ConversionDiskIo,
    written: &[(ChunkId, Bytes)],
    original_disk: DiskId,
    new_disk: DiskId,
    expected_moves: usize,
) {
    assert_eq!(
        expected_moves, 4,
        "10 * 8 MiB on 128 MiB disks must converge in 4 moves without overshoot"
    );
    let usage = context
        .api(Method::GET, "/api/diskdb/usage?dg=1", Value::Null, 200)
        .await;
    let web_disks = usage["disk_groups"][0]["disks"].as_array().unwrap();
    assert_eq!(web_disks.len(), 2, "{usage}");
    let busy_of = |disk_id: DiskId| {
        let hex = format!("{:016x}{:016x}", disk_id.high, disk_id.low);
        web_disks
            .iter()
            .find(|disk| disk["disk_id"].as_str().unwrap().replace('-', "") == hex)
            .unwrap()["busy_bytes"]
            .as_u64()
            .unwrap()
    };
    let strip_bytes = u64::from(STRIP_KIB) * 1024;
    let moved_u64 = u64::try_from(expected_moves).unwrap();
    assert_eq!(busy_of(new_disk), moved_u64 * strip_bytes, "{usage}");
    assert_eq!(
        busy_of(original_disk),
        (CHUNK_COUNT - moved_u64) * strip_bytes,
        "source disk must drop to live busy bytes after compaction: {usage}"
    );

    let mut copies_on_new_disk = 0usize;
    for (id, expected) in written {
        let chunk = chunkdb
            .query_chunk(QueryChunkRequest { chunk_id: Some(*id) })
            .await
            .unwrap()
            .chunk
            .unwrap();
        let segments = mirror_segments(&chunk);
        assert_eq!(segments.len(), 3, "{chunk:?}");
        let unit = u64::from(chunk.strips[0].unit_kb) * 1024;
        for segment in &segments {
            if segment.disk_id == Some(new_disk) {
                copies_on_new_disk += 1;
            }
            let actual = io.read_segment(segment, unit).await.unwrap();
            assert_eq!(actual, *expected, "data mismatch for {id:?} on {segment:?}");
        }
    }
    assert_eq!(copies_on_new_disk, expected_moves);
}

#[tokio::test]
#[ignore = "requires three OCI nodes with shortened rebalance timers"]
async fn added_empty_disk_converges_through_service_timer() {
    let context = TestNativeContext::connect().await;
    start_cluster(&context).await;

    let registry = ServiceRegistryClient::from_shared(context.kv.clone());
    let hardware = HardwareClient::from_shared(context.kv.clone());
    let diskdb = DiskdbClient::new(registry.clone(), Arc::new(DiskdbRpcTransport::new()));
    diskdb.refresh_endpoints().await.unwrap();
    let chunkdb = ChunkdbClient::new(registry.clone(), Arc::new(ChunkdbRpcTransport::new()))
        .with_range_binding(RangeBindingClient::from_shared(context.kv.clone()));
    let io = ConversionDiskIo::connect(&registry, &hardware).await.unwrap();

    let (written, original_disk) = seed_chunks(&chunkdb, &io, &diskdb).await;
    let new_disk = add_empty_disk_via_cli(&context, &diskdb, original_disk).await;
    let freed = wait_convergence(&context, &diskdb).await;

    // Wait more than three planner intervals (plan_interval_secs = 2) and confirm
    // no further relocation journal is created once spread is below threshold.
    tokio::time::sleep(Duration::from_secs(8)).await;
    let after = list_group_journals(&context).await;
    assert_eq!(
        after.len(),
        freed,
        "balanced group must not admit more journals: {after:?}"
    );
    assert!(after
        .iter()
        .all(|journal| RelocationJournalPhase::try_from(journal.phase)
            == Ok(RelocationJournalPhase::SourceFreed)));
    assert!(utilization_spread(&query_group_disks(&diskdb).await) < threshold_spread(THRESHOLD_PCT));

    verify_web_usage_and_data(&context, &chunkdb, &io, &written, original_disk, new_disk, freed).await;
}
