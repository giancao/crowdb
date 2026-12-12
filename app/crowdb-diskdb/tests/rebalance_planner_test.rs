// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The intra-group planner admits only improving moves after sustained skew
//! and reports each owned disk-group's state.

#[allow(dead_code)]
mod common;

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use common::metadata::TestMetadata;
use crowdb_diskdb::bg_task::BgCtx;
use crowdb_diskdb::ddb_config::{DdbConfig, KeepAliveConfig};
use crowdb_diskdb::ddb_kv_client::DdbKvClient;
use crowdb_diskdb::liveness::keepalive::KeepAlive;
use crowdb_diskdb::liveness::lifecycle::StartupPhase;
use crowdb_diskdb::metrics::DiskdbMetrics;
use crowdb_diskdb::model::alloc;
use crowdb_diskdb::model::disk_group::DdbDiskGroup;
use crowdb_diskdb::model::disk_group_container::DdbDiskGroupContainer;
use crowdb_diskdb::rebalance::{
    improves_spread, select_pair, threshold_spread, utilization_spread, DiskLoad, RebalanceClock,
    RebalancePlannerTask, RebalanceZonePacer, RelocationIo, RelocationOwner, RelocationWorker,
    UTILIZATION_SCALE,
};
use crowdb_paxos_kv_client::HardwareClient;
use crowdb_protocol::chunkdb::rpc::{RelocateSegmentHandoffRequest, RelocationHandoffDisposition};
use crowdb_protocol::common::{ChunkId, DiskId, HwStatus, NodeValue, RackValue};
use crowdb_protocol::diskdb::rpc::{
    DiskGroupValue, DiskType, DiskValue, RelocationJournalPhase, RelocationJournalValue, Segment,
};

const INSTANCE_ID: u64 = 999;
const ZONE_COUNT: u32 = 4;
const UNIT_SIZE: u32 = 1024 * 1024;
const MIB: u64 = 1024 * 1024;

fn disk(low: u64) -> DiskId {
    DiskId { high: 0, low }
}

fn load(low: u64, busy_bytes: u64, capacity_bytes: u64) -> DiskLoad {
    DiskLoad {
        disk_id: disk(low),
        busy_bytes,
        capacity_bytes,
    }
}

#[test]
fn only_strictly_improving_moves_with_target_headroom_are_admitted() {
    let equal = [load(1, 50, 100), load(2, 0, 100)];
    assert!(improves_spread(&equal, disk(1), disk(2), 25, 0));
    assert!(improves_spread(&equal, disk(1), disk(2), 40, 0));
    // Moving all 50 bytes only swaps the disks; the spread is unchanged.
    assert!(!improves_spread(&equal, disk(1), disk(2), 50, 0));
    assert!(!improves_spread(&equal, disk(1), disk(2), 60, 0));
    assert!(!improves_spread(&equal, disk(1), disk(2), 0, 0));
    assert!(!improves_spread(&equal, disk(2), disk(1), 10, 0));

    // Tied extremes on both sides (`[50%, 50%, 0%, 0%]`) break ties by
    // reducing the number of extreme disks without allowing a full swap.
    let tied = [
        load(1, 50, 100),
        load(2, 50, 100),
        load(3, 0, 100),
        load(4, 0, 100),
    ];
    assert!(improves_spread(&tied, disk(1), disk(3), 25, 0));
    assert!(improves_spread(&tied, disk(1), disk(3), 40, 0));
    assert!(!improves_spread(&tied, disk(1), disk(3), 50, 0));

    let tied_unequal = [
        load(1, 50, 100),
        load(2, 50, 100),
        load(3, 0, 400),
        load(4, 0, 400),
    ];
    assert!(improves_spread(&tied_unequal, disk(1), disk(3), 50, 0));

    // A lone block on one of three disks crosses the balance point.
    let lone = [load(1, 25, 100), load(2, 0, 100), load(3, 0, 100)];
    assert!(!improves_spread(&lone, disk(1), disk(2), 25, 0));

    // Overshooting both bounds with nonzero minimum is rejected.
    let nonzero_min = [load(1, 60, 100), load(2, 20, 100), load(3, 20, 100)];
    assert!(!improves_spread(&nonzero_min, disk(1), disk(2), 50, 0));

    // Unequal capacities compare fractions, not byte counts.
    let unequal = [load(1, 50, 100), load(2, 0, 400)];
    assert!(improves_spread(&unequal, disk(1), disk(2), 40, 0));
    assert!(improves_spread(&unequal, disk(1), disk(2), 50, 0));

    // Integer percentages would call both spreads 50%; the fixed-point form sees the gain.
    let fine = [load(1, 1_000_001, 2_000_000), load(2, 0, 2_000_000)];
    assert!(improves_spread(&fine, disk(1), disk(2), 1, 0));

    // The target must keep the headroom after receiving the block.
    let room = [load(1, 60, 100), load(2, 0, 100)];
    assert!(improves_spread(&room, disk(1), disk(2), 25, 75));
    assert!(!improves_spread(&room, disk(1), disk(2), 25, 76));
    assert!(!improves_spread(&room, disk(1), disk(2), 25, u64::MAX));

    let huge = [load(1, u64::MAX / 2, u64::MAX), load(2, 0, u64::MAX)];
    assert!(improves_spread(&huge, disk(1), disk(2), u64::MAX / 8, 0));
}

#[test]
fn spread_and_pair_selection_use_fixed_point_utilization() {
    assert_eq!(utilization_spread(&[load(1, 1, 2)]), None);
    assert_eq!(
        utilization_spread(&[load(1, 1, 2), load(2, 1, 4)]),
        Some(UTILIZATION_SCALE / 4)
    );
    assert_eq!(threshold_spread(20), UTILIZATION_SCALE / 5);
    // The coldest of two equally cold disks is the one with the smaller ID.
    assert_eq!(
        select_pair(&[load(3, 0, 100), load(1, 50, 100), load(2, 0, 100)]),
        Some((disk(1), disk(2)))
    );
    assert_eq!(select_pair(&[load(1, 10, 100), load(2, 10, 100)]), None);
    assert_eq!(select_pair(&[load(1, 10, 100)]), None);
}

struct NoopIo;

impl RelocationIo for NoopIo {
    fn copy_and_fsync<'a>(
        &'a self,
        _source: Segment,
        _target: Segment,
        _unit_size: u32,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }
}

/// An owner that returns `Accepted` by default, or `Published` when toggled.
#[derive(Default)]
struct AcceptingOwner {
    handoffs: AtomicUsize,
    publish: AtomicBool,
}

impl RelocationOwner for AcceptingOwner {
    fn handoff<'a>(
        &'a self,
        _request: RelocateSegmentHandoffRequest,
    ) -> Pin<Box<dyn Future<Output = Result<RelocationHandoffDisposition, String>> + Send + 'a>> {
        self.handoffs.fetch_add(1, Ordering::Relaxed);
        let disposition = if self.publish.load(Ordering::Acquire) {
            RelocationHandoffDisposition::Published
        } else {
            RelocationHandoffDisposition::Accepted
        };
        Box::pin(async move { Ok(disposition) })
    }
}

struct InstantPacer;

impl RebalanceZonePacer for InstantPacer {
    fn sleep(&self, _duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async {})
    }
}

#[derive(Default)]
struct TestClock {
    seconds: AtomicU64,
}

impl RebalanceClock for TestClock {
    fn elapsed(&self) -> Duration {
        Duration::from_secs(self.seconds.load(Ordering::Relaxed))
    }
}

/// One rack and node owning one three-disk group per ID; each disk has four
/// 128 MiB zones.
async fn seed_hardware(hw: &HardwareClient, groups: &[u64]) {
    hw.add_rack(
        1,
        &RackValue {
            status: HwStatus::Up as i32,
            node_ids: vec![10],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    hw.add_node(
        1,
        10,
        &NodeValue {
            status: HwStatus::Up as i32,
            disk_group_ids: groups.to_vec(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    for &group in groups {
        hw.add_disk_group(
            1,
            10,
            group,
            &DiskGroupValue {
                status: HwStatus::Up as i32,
                disk_ids: Vec::new(),
                name: String::new(),
            },
        )
        .await
        .unwrap();
        for index in 1..=3 {
            crowdb_paxos_kv_client::test_storage::admit_metadata_disk(
                hw,
                &crowdb_protocol::key::DiskKey {
                    rack_id: 1,
                    node_id: 10,
                    disk_group_id: group,
                    disk_id: disk(group * 10 + index),
                },
                DiskValue {
                    disk_type: DiskType::BlockSsd as i32,
                    capacity_units: 512,
                    zone_size_units: 128,
                    unit_size_bytes: UNIT_SIZE,
                    zone_count: ZONE_COUNT,
                    status: HwStatus::Up as i32,
                    device_path: String::new(),
                },
            )
            .await
            .unwrap();
        }
        hw.set_owner(1, 10, group, INSTANCE_ID, u64::MAX).await.unwrap();
        hw.set_bind(1, 10, group, 0, 1).await.unwrap();
    }
}

struct Fixture {
    _cluster: TestMetadata,
    ctx: BgCtx,
    kv: Arc<DdbKvClient>,
    metrics: DiskdbMetrics,
    owner: Arc<AcceptingOwner>,
    clock: Arc<TestClock>,
    planner: RebalancePlannerTask,
}

impl Fixture {
    async fn start(groups: &[u64], configure: impl FnOnce(&mut DdbConfig)) -> Self {
        let cluster = TestMetadata::start().await;
        seed_hardware(&cluster.make_hardware_client(), groups).await;
        let container = Arc::new(DdbDiskGroupContainer::new(INSTANCE_ID));
        let keepalive = KeepAlive::new(
            cluster.make_hardware_client(),
            cluster.make_service_registry_client(),
            Arc::clone(&container),
            KeepAliveConfig {
                interval: Duration::from_secs(10),
                miss_threshold: 3,
                zone_rotate_count: ZONE_COUNT,
                cas_retry_limit: 100,
                temp_failure_timeout_secs: 900,
            },
        )
        .with_ddb_kv_client(cluster.make_ddb_kv_client());
        assert_eq!(keepalive.tick().await.groups_added, groups.len());
        for &group in groups {
            common::metadata::wait_for_disks_ready(&container, group, 3, ZONE_COUNT).await;
        }
        container.set_lifecycle_phase(StartupPhase::Up);
        let mut settings = DdbConfig::default();
        settings.rebalance.zone_delay_secs = 0;
        configure(&mut settings);
        let config = Arc::new(ArcSwap::from_pointee(settings));
        let kv = Arc::new(cluster.make_ddb_kv_client());
        let metrics = DiskdbMetrics::disabled();
        let owner = Arc::new(AcceptingOwner::default());
        let clock = Arc::new(TestClock::default());
        let worker = Arc::new(RelocationWorker::new(owner.clone(), Arc::new(NoopIo)));
        let planner = RebalancePlannerTask::new(worker, Arc::clone(&config))
            .with_pacer_for_tests(Arc::new(InstantPacer))
            .with_clock_for_tests(clock.clone());
        let ctx = BgCtx {
            container,
            kv: Arc::clone(&kv),
            metrics: metrics.clone(),
            config,
        };
        Self {
            _cluster: cluster,
            ctx,
            kv,
            metrics,
            owner,
            clock,
            planner,
        }
    }

    fn group(&self, id: u64) -> Arc<DdbDiskGroup> {
        self.ctx.container.get_disk_group(id).unwrap()
    }

    /// Commit one `units` MiB block on `disk_id` of group `id`.
    async fn place_units(&self, id: u64, disk_id: DiskId, units: u32, owner: u64) -> Segment {
        let dg = self.group(id);
        let others: Vec<_> = dg
            .disk_snapshot()
            .iter()
            .map(|disk| disk.disk_id)
            .filter(|disk| *disk != disk_id)
            .collect();
        let block = alloc::allocate_blocks(
            &dg,
            units,
            1,
            &others,
            false,
            &ChunkId { high: 80, low: owner },
            UNIT_SIZE,
            &self.kv,
            100,
            ZONE_COUNT,
            &self.metrics,
        )
        .await
        .unwrap()
        .remove(0);
        assert_eq!(block.disk_id, Some(disk_id));
        alloc::commit_blocks(&dg, &[block], &self.kv, &self.metrics)
            .await
            .unwrap();
        block
    }

    /// Commit one 128 MiB block on `disk_id` of group `id`.
    async fn place(&self, id: u64, disk_id: DiskId, owner: u64) -> Segment {
        self.place_units(id, disk_id, 128, owner).await
    }

    fn disk_busy_bytes(&self, id: u64, disk_id: DiskId) -> u64 {
        self.group(id)
            .aggregate_usage()
            .disks
            .into_iter()
            .find(|usage| usage.disk_id == disk_id)
            .unwrap()
            .busy_bytes
    }

    async fn cycle_at(&self, seconds: u64) {
        self.clock.seconds.store(seconds, Ordering::Relaxed);
        self.planner.run_once_for_tests(&self.ctx).await;
    }

    async fn journals(&self, id: u64) -> Vec<RelocationJournalValue> {
        self.kv
            .list_relocation_journals((0, 1))
            .await
            .unwrap()
            .into_iter()
            .map(|(_, journal)| journal)
            .filter(|journal| journal.target_disk_group_id == id)
            .collect()
    }

    /// Observing, moving, balanced and stalled group counts.
    fn states(&self) -> [u64; 4] {
        [
            self.metrics.rebalance_groups_observing.snapshot(),
            self.metrics.rebalance_groups_moving.snapshot(),
            self.metrics.rebalance_groups_balanced.snapshot(),
            self.metrics.rebalance_groups_stalled.snapshot(),
        ]
    }

    fn set_status(&self, id: u64, disk_id: DiskId, status: HwStatus) {
        let dg = self.group(id);
        dg.disk_snapshot()
            .iter()
            .find(|disk| disk.disk_id == disk_id)
            .unwrap()
            .set_effective_status(status);
        dg.rebuild_allocating_disks();
    }
}

#[tokio::test]
async fn sustained_skew_admits_one_improving_move_and_each_group_reports_its_state() {
    // 100 stays empty, 101 skews late, 102 has an improving layout, 103 only a lone block.
    let fixture = Fixture::start(&[100, 101, 102, 103], |settings| {
        settings.rebalance.min_target_free_bytes = 0;
        settings.rebalance.max_jobs_per_cycle = 4;
    })
    .await;
    assert_eq!(fixture.planner_hysteresis(), 600);
    fixture.place(102, disk(1021), 1).await;
    fixture.place(102, disk(1021), 2).await;
    fixture.place(103, disk(1031), 3).await;

    fixture.cycle_at(0).await;
    assert_eq!(fixture.states(), [2, 0, 2, 0]);
    for group in [100, 101, 102, 103] {
        assert!(fixture.journals(group).await.is_empty());
    }

    fixture.cycle_at(599).await;
    assert_eq!(fixture.states(), [2, 0, 2, 0]);
    assert!(fixture.journals(102).await.is_empty());

    fixture.place(101, disk(1011), 4).await;
    fixture.place(101, disk(1011), 5).await;
    fixture.cycle_at(600).await;
    // 102 has waited the full interval; 103's only block cannot improve; 101 just started.
    assert_eq!(fixture.states(), [1, 1, 1, 1]);
    let moved = fixture.journals(102).await;
    assert_eq!(moved.len(), 1);
    assert_eq!(moved[0].source.unwrap().disk_id, Some(disk(1021)));
    assert_eq!(moved[0].target.unwrap().disk_id, Some(disk(1022)));
    assert!(fixture.journals(103).await.is_empty());
    assert_eq!(fixture.metrics.rebalance_plan_count.snapshot(), 1);

    fixture.cycle_at(1199).await;
    assert_eq!(fixture.states(), [1, 1, 1, 1]);
    assert!(fixture.journals(101).await.is_empty());
    assert_eq!(
        fixture.journals(102).await.len(),
        1,
        "one active relocation per group"
    );

    fixture.cycle_at(1200).await;
    assert_eq!(fixture.states(), [0, 2, 1, 1]);
    assert_eq!(fixture.journals(101).await.len(), 1);
    assert_eq!(fixture.metrics.rebalance_plan_count.snapshot(), 2);
}

#[tokio::test]
async fn target_headroom_decides_between_stalled_and_moving() {
    let fixture = Fixture::start(&[100], |settings| {
        settings.rebalance.hysteresis_secs = 0;
        // A 512 MiB target keeping 384 MiB + 1 B free cannot take a 128 MiB block.
        settings.rebalance.min_target_free_bytes = 384 * MIB + 1;
    })
    .await;
    fixture.place(100, disk(1001), 1).await;
    fixture.place(100, disk(1001), 2).await;
    fixture.cycle_at(0).await;
    assert_eq!(fixture.states(), [0, 0, 0, 1]);
    assert!(fixture.journals(100).await.is_empty());

    let mut settings = (**fixture.ctx.config.load()).clone();
    settings.rebalance.min_target_free_bytes = 384 * MIB;
    fixture.ctx.config.store(Arc::new(settings));
    fixture.cycle_at(1).await;
    assert_eq!(fixture.states(), [0, 1, 0, 0]);
    assert_eq!(fixture.journals(100).await.len(), 1);
}

#[tokio::test]
async fn unallocatable_disks_start_nothing_and_an_existing_journal_still_resumes() {
    let fixture = Fixture::start(&[100], |settings| {
        settings.rebalance.hysteresis_secs = 0;
        settings.rebalance.min_target_free_bytes = 0;
    })
    .await;
    fixture.place(100, disk(1001), 1).await;
    fixture.place(100, disk(1001), 2).await;

    // With both peers excluded only one allocatable disk remains.
    fixture.set_status(100, disk(1002), HwStatus::Offline);
    fixture.set_status(100, disk(1003), HwStatus::Offline);
    fixture.cycle_at(0).await;
    assert_eq!(fixture.states(), [0, 0, 1, 0]);
    assert!(fixture.journals(100).await.is_empty());

    fixture.set_status(100, disk(1003), HwStatus::Up);
    fixture.cycle_at(1).await;
    let journals = fixture.journals(100).await;
    assert_eq!(journals.len(), 1);
    assert_eq!(journals[0].target.unwrap().disk_id, Some(disk(1003)));
    assert_eq!(
        RelocationJournalPhase::try_from(journals[0].phase),
        Ok(RelocationJournalPhase::Accepted)
    );

    // The target and then every disk leave Up; the journal keeps resuming and nothing new starts.
    let handoffs = fixture.owner.handoffs.load(Ordering::Relaxed);
    fixture.set_status(100, disk(1003), HwStatus::Offline);
    fixture.cycle_at(2).await;
    fixture.set_status(100, disk(1001), HwStatus::Offline);
    fixture.cycle_at(3).await;
    assert_eq!(fixture.states(), [0, 1, 0, 0]);
    assert_eq!(fixture.journals(100).await.len(), 1);
    assert!(fixture.owner.handoffs.load(Ordering::Relaxed) >= handoffs + 2);
}

#[tokio::test]
async fn completed_move_compacts_source_and_prevents_high_skew_overshoot() {
    let fixture = Fixture::start(&[100], |settings| {
        settings.rebalance.hysteresis_secs = 0;
        settings.rebalance.min_target_free_bytes = 0;
    })
    .await;
    fixture.owner.publish.store(true, Ordering::Release);
    fixture.set_status(100, disk(1003), HwStatus::Offline);
    // 6 * 64 MiB = 384 MiB on a 512 MiB disk (75% vs 0%, > 2 * 20% threshold).
    for owner in 1..=6 {
        fixture.place_units(100, disk(1001), 64, owner).await;
    }
    assert_eq!(fixture.disk_busy_bytes(100, disk(1001)), 384 * MIB);
    assert_eq!(fixture.disk_busy_bytes(100, disk(1002)), 0);

    // Move 1: 320 / 64 MiB (62.5% / 12.5%, spread 50%), completed in-cycle -> Observing, plan_count 0.
    fixture.cycle_at(0).await;
    assert_eq!(fixture.disk_busy_bytes(100, disk(1001)), 320 * MIB);
    assert_eq!(fixture.disk_busy_bytes(100, disk(1002)), 64 * MIB);
    assert_eq!(fixture.states(), [1, 0, 0, 0]);
    assert_eq!(fixture.metrics.rebalance_plan_count.snapshot(), 0);

    // Move 2: 256 / 128 MiB (50% / 25%, spread 25%).
    fixture.cycle_at(1).await;
    assert_eq!(fixture.disk_busy_bytes(100, disk(1001)), 256 * MIB);
    assert_eq!(fixture.disk_busy_bytes(100, disk(1002)), 128 * MIB);
    assert_eq!(fixture.states(), [1, 0, 0, 0]);
    assert_eq!(fixture.metrics.rebalance_plan_count.snapshot(), 0);

    // Move 3: 192 / 192 MiB (37.5% / 37.5%, spread 0%) -> Balanced immediately in the same cycle.
    fixture.cycle_at(2).await;
    assert_eq!(fixture.disk_busy_bytes(100, disk(1001)), 192 * MIB);
    assert_eq!(fixture.disk_busy_bytes(100, disk(1002)), 192 * MIB);
    assert_eq!(fixture.states(), [0, 0, 1, 0]);
    assert_eq!(fixture.metrics.rebalance_plan_count.snapshot(), 0);
    assert_eq!(fixture.journals(100).await.len(), 3);

    // No overshoot or additional journal on subsequent cycles.
    fixture.cycle_at(3).await;
    assert_eq!(fixture.states(), [0, 0, 1, 0]);
    assert_eq!(fixture.journals(100).await.len(), 3);
}

#[tokio::test]
async fn resume_completion_compacts_source_and_clears_moving_in_the_same_cycle() {
    let fixture = Fixture::start(&[100], |settings| {
        settings.rebalance.hysteresis_secs = 0;
        settings.rebalance.min_target_free_bytes = 0;
    })
    .await;
    fixture.set_status(100, disk(1003), HwStatus::Offline);
    fixture.place(100, disk(1001), 1).await;
    fixture.place(100, disk(1001), 2).await;

    fixture.cycle_at(0).await;
    assert_eq!(fixture.states(), [0, 1, 0, 0]);
    assert_eq!(fixture.metrics.rebalance_plan_count.snapshot(), 1);

    fixture.owner.publish.store(true, Ordering::Release);
    fixture.cycle_at(1).await;
    assert_eq!(fixture.disk_busy_bytes(100, disk(1001)), 128 * MIB);
    assert_eq!(fixture.disk_busy_bytes(100, disk(1002)), 128 * MIB);
    assert_eq!(fixture.states(), [0, 0, 1, 0]);
    assert_eq!(fixture.metrics.rebalance_plan_count.snapshot(), 0);
}

#[tokio::test]
async fn disabled_rebalance_reports_stalled_for_skewed_groups_only() {
    let fixture = Fixture::start(&[100, 101], |settings| {
        settings.rebalance.enabled = false;
        settings.rebalance.hysteresis_secs = 0;
        settings.rebalance.min_target_free_bytes = 0;
    })
    .await;
    fixture.place(101, disk(1011), 1).await;
    fixture.place(101, disk(1011), 2).await;

    fixture.cycle_at(0).await;
    assert_eq!(fixture.states(), [0, 0, 1, 1]);
    assert!(fixture.journals(100).await.is_empty());
    assert!(fixture.journals(101).await.is_empty());
}

#[tokio::test]
async fn fragmented_target_skips_unplaceable_block_for_a_smaller_improving_block() {
    let fixture = Fixture::start(&[100], |settings| {
        settings.rebalance.hysteresis_secs = 0;
        settings.rebalance.min_target_free_bytes = 0;
    })
    .await;
    fixture.set_status(100, disk(1003), HwStatus::Offline);
    // Source disk 1001: one 128 MiB block in zone 0 and one 32 MiB block in zone 1 (31.25% used).
    fixture.place_units(100, disk(1001), 128, 1).await;
    fixture.place_units(100, disk(1001), 32, 2).await;
    // Target disk 1002: 1 MiB in each of the 4 zones leaves max contiguous run = 127 < 128.
    for owner in 10..14 {
        fixture.place_units(100, disk(1002), 1, owner).await;
    }

    fixture.cycle_at(0).await;
    assert_eq!(fixture.states(), [0, 1, 0, 0]);
    let journals = fixture.journals(100).await;
    assert_eq!(journals.len(), 1);
    assert_eq!(journals[0].source.unwrap().unit_count, 32);
}

impl Fixture {
    fn planner_hysteresis(&self) -> u32 {
        self.ctx.config.load().rebalance.hysteresis_secs
    }
}
