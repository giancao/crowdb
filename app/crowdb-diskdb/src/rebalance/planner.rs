// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Intra-group planner that admits only improving moves after sustained skew,
//! one relocation per disk-group, with serial zone traversal.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use crowdb_protocol::common::DiskId;
use crowdb_protocol::diskdb::rpc::{CommitState, RelocationJournalPhase, Segment};

use crate::bg_task::{BackgroundTask, BgCtx, CycleFut, Trigger};
use crate::ddb_config::{DdbConfig, RebalanceConfig};
use crate::model::disk_group::DdbDiskGroup;

use super::RelocationWorker;

pub trait RebalanceZonePacer: Send + Sync + 'static {
    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
}

struct TokioRebalanceZonePacer;

impl RebalanceZonePacer for TokioRebalanceZonePacer {
    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(tokio::time::sleep(duration))
    }
}

/// Monotonic time for the sustained-skew observation.
pub trait RebalanceClock: Send + Sync + 'static {
    /// Time elapsed since an arbitrary fixed origin.
    fn elapsed(&self) -> Duration;
}

struct MonotonicClock(Instant);

impl RebalanceClock for MonotonicClock {
    fn elapsed(&self) -> Duration {
        self.0.elapsed()
    }
}

/// Fixed-point scale of one utilization: a full disk is `10^12`.
pub const UTILIZATION_SCALE: u128 = 1_000_000_000_000;

/// The usage of one allocatable disk with nonzero capacity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskLoad {
    pub disk_id: DiskId,
    pub busy_bytes: u64,
    pub capacity_bytes: u64,
}

impl DiskLoad {
    fn utilization(self) -> u128 {
        u128::from(self.busy_bytes) * UTILIZATION_SCALE / u128::from(self.capacity_bytes.max(1))
    }
}

/// What an owned disk-group is doing, as recounted by each planner cycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RebalanceGroupState {
    /// Skewed, but not yet for the hysteresis interval or not yet given a job.
    Observing,
    /// A relocation journal is not yet terminal.
    Moving,
    /// Not skewed, or fewer than two allocatable disks.
    Balanced,
    /// Skewed long enough, but no block improves the spread, or planning is off.
    Stalled,
}

/// The threshold spread for an integer percentage, in [`UTILIZATION_SCALE`] units.
#[must_use]
pub fn threshold_spread(pct: u32) -> u128 {
    u128::from(pct) * UTILIZATION_SCALE / 100
}

/// Minimum, maximum utilization and count of disks sitting at either extreme.
fn spread_bounds(loads: &[DiskLoad]) -> Option<(u128, u128, usize)> {
    if loads.len() < 2 {
        return None;
    }
    let (min, max) = loads
        .iter()
        .map(|load| load.utilization())
        .fold((u128::MAX, 0), |(min, max), value| {
            (min.min(value), max.max(value))
        });
    let extremes = loads
        .iter()
        .filter(|load| {
            let value = load.utilization();
            value == min || value == max
        })
        .count();
    Some((min, max, extremes))
}

/// Highest minus lowest utilization, or `None` with fewer than two disks.
#[must_use]
pub fn utilization_spread(loads: &[DiskLoad]) -> Option<u128> {
    let (min, max, _) = spread_bounds(loads)?;
    Some(max - min)
}

/// The hottest disk as the source and the coldest as the target; equal
/// utilizations prefer the smaller disk ID.
#[must_use]
pub fn select_pair(loads: &[DiskLoad]) -> Option<(DiskId, DiskId)> {
    if loads.len() < 2 {
        return None;
    }
    let key = |load: &&DiskLoad| (load.utilization(), load.disk_id.high, load.disk_id.low);
    let coldest = loads.iter().min_by_key(key)?;
    let hottest = loads.iter().max_by_key(|load| {
        (
            load.utilization(),
            std::cmp::Reverse((load.disk_id.high, load.disk_id.low)),
        )
    })?;
    (hottest.disk_id != coldest.disk_id).then_some((hottest.disk_id, coldest.disk_id))
}

/// Whether moving `block_bytes` from `source` to `target` strictly improves
/// balance and leaves the target at least `min_target_free_bytes` free.
///
/// Balance improves when the projected spread is strictly smaller, or when the
/// spread and its `[min, max]` bounds are unchanged while fewer disks remain at
/// either extreme (breaking multi-disk ties such as `[50%, 50%, 0%, 0%]` without
/// allowing oscillation).
#[must_use]
pub fn improves_spread(
    loads: &[DiskLoad],
    source: DiskId,
    target: DiskId,
    block_bytes: u64,
    min_target_free_bytes: u64,
) -> bool {
    let (Some(source_load), Some(target_load)) = (
        loads.iter().find(|load| load.disk_id == source),
        loads.iter().find(|load| load.disk_id == target),
    ) else {
        return false;
    };
    let room = target_load.capacity_bytes.saturating_sub(target_load.busy_bytes);
    if source == target
        || block_bytes == 0
        || block_bytes > source_load.busy_bytes
        || block_bytes
            .checked_add(min_target_free_bytes)
            .map_or(true, |needed| needed > room)
    {
        return false;
    }
    let Some((before_min, before_max, before_extremes)) = spread_bounds(loads) else {
        return false;
    };
    let before = before_max - before_min;
    let projected: Vec<_> = loads
        .iter()
        .map(|load| {
            let busy_bytes = if load.disk_id == source {
                load.busy_bytes - block_bytes
            } else if load.disk_id == target {
                load.busy_bytes + block_bytes
            } else {
                load.busy_bytes
            };
            DiskLoad { busy_bytes, ..*load }
        })
        .collect();
    let Some((after_min, after_max, after_extremes)) = spread_bounds(&projected) else {
        return false;
    };
    let after = after_max - after_min;
    after < before
        || (after == before
            && after_min == before_min
            && after_max == before_max
            && after_extremes < before_extremes)
}

/// Allocatable disks with nonzero capacity in a stable order.
fn allocatable_loads(dg: &DdbDiskGroup) -> Vec<DiskLoad> {
    let allocatable: HashSet<_> = dg
        .disk_snapshot()
        .iter()
        .filter(|disk| disk.allocatable())
        .map(|disk| disk.disk_id)
        .collect();
    let mut loads: Vec<_> = dg
        .aggregate_usage()
        .disks
        .into_iter()
        .filter(|usage| allocatable.contains(&usage.disk_id) && usage.capacity_bytes != 0)
        .map(|usage| DiskLoad {
            disk_id: usage.disk_id,
            busy_bytes: usage.busy_bytes,
            capacity_bytes: usage.capacity_bytes,
        })
        .collect();
    loads.sort_unstable_by_key(|load| (load.disk_id.high, load.disk_id.low));
    loads
}

pub struct RebalancePlannerTask {
    worker: Arc<RelocationWorker>,
    config: Arc<ArcSwap<DdbConfig>>,
    pacer: Arc<dyn RebalanceZonePacer>,
    clock: Arc<dyn RebalanceClock>,
    /// When each owned disk-group was first seen above the threshold. Only the
    /// planner cycle writes it; a restart starts empty.
    skewed_since: ArcSwap<HashMap<u64, Duration>>,
}

enum ResumeStatus {
    /// Failed to list relocation journals from KV.
    ListError,
    /// At least one relocation journal remains non-terminal after resuming.
    StillActive,
    /// Had active journal(s) and all reached a terminal phase in this cycle.
    Completed,
    /// Had no active relocation journal.
    NoneActive,
}

enum SourceSearch {
    Found(Segment),
    Stalled,
    ReadError,
}

impl RebalancePlannerTask {
    #[must_use]
    pub fn new(worker: Arc<RelocationWorker>, config: Arc<ArcSwap<DdbConfig>>) -> Self {
        Self {
            worker,
            config,
            pacer: Arc::new(TokioRebalanceZonePacer),
            clock: Arc::new(MonotonicClock(Instant::now())),
            skewed_since: ArcSwap::from_pointee(HashMap::new()),
        }
    }

    #[cfg(feature = "test-util")]
    #[must_use]
    pub fn with_pacer_for_tests(mut self, pacer: Arc<dyn RebalanceZonePacer>) -> Self {
        self.pacer = pacer;
        self
    }

    #[cfg(feature = "test-util")]
    #[must_use]
    pub fn with_clock_for_tests(mut self, clock: Arc<dyn RebalanceClock>) -> Self {
        self.clock = clock;
        self
    }

    #[cfg(feature = "test-util")]
    pub async fn run_once_for_tests(&self, ctx: &BgCtx) {
        self.run_once(ctx).await;
    }

    async fn run_once(&self, ctx: &BgCtx) {
        if !ctx.container.lifecycle_phase().allows_mutating_rpcs() {
            return;
        }
        let settings = self.config.load().rebalance.clone();
        let now = self.clock.elapsed();
        let threshold = threshold_spread(settings.imbalance_threshold_pct);
        let hysteresis = Duration::from_secs(u64::from(settings.hysteresis_secs));
        let previous = self.skewed_since.load_full();
        let mut skewed_since = HashMap::new();
        let mut counts = [0u64; 4];
        let mut started = 0;
        let mut disk_group_ids = ctx.container.disk_group_ids();
        disk_group_ids.sort_unstable();
        for disk_group_id in disk_group_ids {
            let Some(dg) = ctx.container.get_disk_group(disk_group_id) else {
                continue;
            };
            let resume_status = self.resume_active(ctx, &dg).await;
            let loads = allocatable_loads(&dg);
            let since = utilization_spread(&loads)
                .is_some_and(|spread| spread >= threshold)
                .then(|| *previous.get(&disk_group_id).unwrap_or(&now));
            if let Some(since) = since {
                skewed_since.insert(disk_group_id, since);
            }
            let state = match (resume_status, since) {
                (ResumeStatus::StillActive, _) => RebalanceGroupState::Moving,
                (ResumeStatus::ListError, _) => RebalanceGroupState::Observing,
                (ResumeStatus::Completed, None) => RebalanceGroupState::Balanced,
                (ResumeStatus::Completed, Some(_)) => RebalanceGroupState::Observing,
                (ResumeStatus::NoneActive, None) => RebalanceGroupState::Balanced,
                (ResumeStatus::NoneActive, Some(_)) if !settings.enabled => RebalanceGroupState::Stalled,
                (ResumeStatus::NoneActive, Some(since)) if now.saturating_sub(since) < hysteresis => {
                    RebalanceGroupState::Observing
                }
                (ResumeStatus::NoneActive, Some(_)) if started >= settings.max_jobs_per_cycle => {
                    RebalanceGroupState::Observing
                }
                (ResumeStatus::NoneActive, Some(_)) => {
                    let (state, admitted) = self.start_move(ctx, &dg, &loads, &settings, threshold).await;
                    if admitted {
                        started += 1;
                    }
                    if state == RebalanceGroupState::Balanced {
                        skewed_since.remove(&disk_group_id);
                    }
                    state
                }
            };
            counts[state as usize] += 1;
        }
        self.skewed_since.store(Arc::new(skewed_since));
        let [observing, moving, balanced, stalled] = counts;
        ctx.metrics.rebalance_groups_observing.set(observing);
        ctx.metrics.rebalance_groups_moving.set(moving);
        ctx.metrics.rebalance_groups_balanced.set(balanced);
        ctx.metrics.rebalance_groups_stalled.set(stalled);
        self.refresh_plan_metrics(ctx).await;
    }

    /// Admit the first improving block from the hottest disk to the coldest.
    /// Returns the group's post-cycle state and whether a new relocation job
    /// was admitted against `max_jobs_per_cycle`.
    async fn start_move(
        &self,
        ctx: &BgCtx,
        dg: &Arc<DdbDiskGroup>,
        loads: &[DiskLoad],
        settings: &RebalanceConfig,
        threshold: u128,
    ) -> (RebalanceGroupState, bool) {
        let disk_group_id = dg.disk_group_id;
        let Some((source_disk, target_disk)) = select_pair(loads) else {
            return (RebalanceGroupState::Balanced, false);
        };
        let source = match self
            .find_source(ctx, dg, loads, source_disk, target_disk, settings)
            .await
        {
            SourceSearch::Found(segment) => segment,
            SourceSearch::Stalled => return (RebalanceGroupState::Stalled, false),
            SourceSearch::ReadError => return (RebalanceGroupState::Observing, false),
        };
        match self.worker.reserve(ctx, dg, source, target_disk).await {
            Ok((key, mut journal)) => {
                if let Err(error) = self.worker.resume(ctx, dg, &key, &mut journal).await {
                    ctx.metrics.rebalance_errors_total.inc();
                    tracing::warn!(disk_group_id, %error, "relocation job did not advance");
                }
                if terminal(journal.phase) {
                    self.compact_terminal_zone(ctx, dg, &journal).await;
                    let after = allocatable_loads(dg);
                    let skewed = utilization_spread(&after).is_some_and(|spread| spread >= threshold);
                    let state = if skewed {
                        RebalanceGroupState::Observing
                    } else {
                        RebalanceGroupState::Balanced
                    };
                    (state, true)
                } else {
                    (RebalanceGroupState::Moving, true)
                }
            }
            Err(error) => {
                ctx.metrics.rebalance_errors_total.inc();
                tracing::warn!(disk_group_id, %error, "relocation target reservation failed");
                (RebalanceGroupState::Observing, false)
            }
        }
    }

    /// Resume every non-terminal journal of this disk-group.
    async fn resume_active(&self, ctx: &BgCtx, dg: &Arc<DdbDiskGroup>) -> ResumeStatus {
        let journals = match ctx.kv.list_relocation_journals(dg.bind()).await {
            Ok(journals) => journals,
            Err(error) => {
                ctx.metrics.rebalance_errors_total.inc();
                tracing::warn!(disk_group_id = dg.disk_group_id, %error, "could not list relocation journals");
                return ResumeStatus::ListError;
            }
        };
        let mut had_active = false;
        let mut still_active = false;
        for (key, mut journal) in journals {
            if journal.target_disk_group_id != dg.disk_group_id || terminal(journal.phase) {
                continue;
            }
            had_active = true;
            if let Err(error) = self.worker.resume(ctx, dg, &key, &mut journal).await {
                ctx.metrics.rebalance_errors_total.inc();
                tracing::warn!(disk_group_id = dg.disk_group_id, %error, "relocation resume failed");
            }
            if terminal(journal.phase) {
                self.compact_terminal_zone(ctx, dg, &journal).await;
            } else {
                still_active = true;
            }
        }
        if !had_active {
            ResumeStatus::NoneActive
        } else if still_active {
            ResumeStatus::StillActive
        } else {
            ResumeStatus::Completed
        }
    }

    /// Best-effort compaction of the zone freed by a terminal intra-group
    /// relocation so subsequent cycles observe live usage instead of
    /// uncompacted frees.
    async fn compact_terminal_zone(
        &self,
        ctx: &BgCtx,
        dg: &Arc<DdbDiskGroup>,
        journal: &crowdb_protocol::diskdb::rpc::RelocationJournalValue,
    ) {
        let segment = match RelocationJournalPhase::try_from(journal.phase) {
            Ok(RelocationJournalPhase::SourceFreed) => journal.source,
            Ok(RelocationJournalPhase::Discarded) => journal.target,
            _ => return,
        };
        let Some(segment) = segment else {
            return;
        };
        let Some(disk_id) = segment.disk_id else {
            return;
        };
        let Some(disk) = dg
            .disk_snapshot()
            .iter()
            .find(|disk| disk.disk_id == disk_id)
            .cloned()
        else {
            return;
        };
        let Some(zone) = disk
            .zones
            .load()
            .iter()
            .find(|zone| zone.zone_index == segment.zone_index)
            .cloned()
        else {
            return;
        };
        let scoped_kv = ctx.kv.for_group(dg);
        if let Err(error) = crate::recovery::compaction::compact_zone(
            &scoped_kv,
            dg.bind(),
            disk_id,
            &zone,
            segment.zone_index,
            &ctx.metrics,
        )
        .await
        {
            tracing::warn!(
                disk_group_id = dg.disk_group_id,
                ?disk_id,
                zone_index = segment.zone_index,
                %error,
                "post-relocation zone compaction deferred"
            );
        }
    }

    async fn refresh_plan_metrics(&self, ctx: &BgCtx) {
        let mut count = 0u64;
        let mut blocks = 0u64;
        for disk_group_id in ctx.container.disk_group_ids() {
            let Some(dg) = ctx.container.get_disk_group(disk_group_id) else {
                continue;
            };
            let Ok(journals) = ctx.kv.list_relocation_journals(dg.bind()).await else {
                continue;
            };
            for (_, journal) in journals {
                if journal.target_disk_group_id != dg.disk_group_id || terminal(journal.phase) {
                    continue;
                }
                count = count.saturating_add(1);
                blocks =
                    blocks.saturating_add(u64::from(journal.source.map_or(0, |source| source.unit_count)));
            }
        }
        ctx.metrics.rebalance_plan_count.set(count);
        ctx.metrics.rebalance_planned_blocks.set(blocks);
    }

    async fn find_source(
        &self,
        ctx: &BgCtx,
        dg: &Arc<DdbDiskGroup>,
        loads: &[DiskLoad],
        source_disk: DiskId,
        target_disk: DiskId,
        settings: &RebalanceConfig,
    ) -> SourceSearch {
        let disks = dg.disk_snapshot();
        let Some(disk) = disks.iter().find(|disk| disk.disk_id == source_disk).cloned() else {
            return SourceSearch::Stalled;
        };
        let target_max_run = disks
            .iter()
            .find(|disk| disk.disk_id == target_disk)
            .map_or(0, |disk| {
                disk.zones
                    .load()
                    .iter()
                    .filter(|zone| zone.allocatable())
                    .map(|zone| zone.largest_contiguous_free_run())
                    .max()
                    .unwrap_or(0)
            });
        if target_max_run == 0 {
            return SourceSearch::Stalled;
        }
        let unit_size = u64::from(disk.disk_value.unit_size_bytes);
        let mut zones = disk.zones.load().as_ref().clone();
        zones.sort_unstable_by_key(|zone| zone.zone_index);
        let mut had_error = false;
        for zone in zones {
            let records = ctx
                .kv
                .read_zone_records(dg.bind(), &source_disk, zone.zone_index)
                .await;
            let delay = self.config.load().rebalance.zone_delay_secs;
            if delay != 0 {
                self.pacer.sleep(Duration::from_secs(u64::from(delay))).await;
            }
            let records = match records {
                Ok(records) => records,
                Err(error) => {
                    had_error = true;
                    ctx.metrics.rebalance_errors_total.inc();
                    tracing::warn!(
                        disk_group_id = dg.disk_group_id,
                        ?source_disk,
                        zone_index = zone.zone_index,
                        %error,
                        "could not read zone records for rebalance"
                    );
                    continue;
                }
            };
            let freed: HashSet<_> = records
                .free
                .iter()
                .map(|record| (record.key.unit_offset, record.key.allocation_ts))
                .collect();
            if let Some(record) = records.busy.into_iter().find(|record| {
                record.value.commit_state == CommitState::Committed as i32
                    && record.value.owner_chunk.is_some()
                    && record.value.unit_count <= target_max_run
                    && !freed.contains(&(record.key.unit_offset, record.value.allocation_ts))
                    && improves_spread(
                        loads,
                        source_disk,
                        target_disk,
                        u64::from(record.value.unit_count).saturating_mul(unit_size),
                        settings.min_target_free_bytes,
                    )
            }) {
                return SourceSearch::Found(Segment {
                    disk_id: Some(source_disk),
                    zone_index: record.key.zone_index,
                    unit_offset: record.key.unit_offset,
                    unit_count: record.value.unit_count,
                    owner_chunk: record.value.owner_chunk,
                    allocation_ts: record.value.allocation_ts,
                });
            }
        }
        if had_error {
            SourceSearch::ReadError
        } else {
            SourceSearch::Stalled
        }
    }
}

impl BackgroundTask for RebalancePlannerTask {
    fn run_cycle<'a>(&'a self, ctx: &'a BgCtx) -> CycleFut<'a> {
        Box::pin(async move {
            self.run_once(ctx).await;
            Ok(())
        })
    }

    fn trigger(&self) -> Trigger {
        let config = Arc::clone(&self.config);
        Trigger::TimerFn(Box::new(move || {
            Duration::from_secs(u64::from(config.load().rebalance.plan_interval_secs))
        }))
    }

    fn name(&self) -> &'static str {
        "rebalance-planner"
    }
}

fn terminal(raw: i32) -> bool {
    matches!(
        RelocationJournalPhase::try_from(raw),
        Ok(RelocationJournalPhase::SourceFreed | RelocationJournalPhase::Discarded)
    )
}
