// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Unified per-domain slow chunk scanner that fetches one `list_chunks` batch
//! and dispatches it across every enabled maintenance checker with rate limits.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use arc_swap::ArcSwapOption;
use crowdb_protocol::common::ChunkId;
use tracing::warn;

use crate::compaction::CompactionCoordinator;
use crate::conversion::ConversionCoordinator;
use crate::lifecycle::LifecycleHandler;
use crate::placement_rebalance::PlacementRebalancePlanner;
use crate::placement_repair::PlacementRepairCoordinator;
use crate::repair::RepairCoordinator;

/// Counts admitted by one pass of [`ChunkMaintenanceScanner`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct MaintenanceScanStats {
    pub chunks_scanned: u64,
    pub conversion_admitted: u64,
    pub compaction_admitted: u64,
    pub repair_admitted: u64,
    pub placement_repair_admitted: u64,
    pub rebalance_moves: u64,
}

/// Scans owned chunks once per cycle and fans out checks to enabled
/// maintenance coordinators without repeating full-KV listings.
pub struct ChunkMaintenanceScanner {
    lifecycle: Arc<LifecycleHandler>,
    scan_cursor: ArcSwapOption<ChunkId>,
    batch_size: u32,
    conversion: Option<Arc<ConversionCoordinator>>,
    compaction: Option<Arc<CompactionCoordinator>>,
    repair: Option<Arc<RepairCoordinator>>,
    placement_repair: Option<Arc<PlacementRepairCoordinator>>,
    placement_rebalance: Option<Arc<PlacementRebalancePlanner>>,
    rebalance_interval_ms: u64,
    last_rebalance_ms: AtomicU64,
}

impl ChunkMaintenanceScanner {
    #[must_use]
    pub fn new(lifecycle: Arc<LifecycleHandler>, batch_size: u32) -> Self {
        Self {
            lifecycle,
            scan_cursor: ArcSwapOption::empty(),
            batch_size: batch_size.max(1),
            conversion: None,
            compaction: None,
            repair: None,
            placement_repair: None,
            placement_rebalance: None,
            rebalance_interval_ms: 0,
            last_rebalance_ms: AtomicU64::new(0),
        }
    }

    #[must_use]
    pub fn with_conversion(mut self, conversion: Arc<ConversionCoordinator>) -> Self {
        self.conversion = Some(conversion);
        self
    }

    #[must_use]
    pub fn with_compaction(mut self, compaction: Arc<CompactionCoordinator>) -> Self {
        self.compaction = Some(compaction);
        self
    }

    #[must_use]
    pub fn with_repair(mut self, repair: Arc<RepairCoordinator>) -> Self {
        self.repair = Some(repair);
        self
    }

    #[must_use]
    pub fn with_placement_repair(mut self, placement_repair: Arc<PlacementRepairCoordinator>) -> Self {
        self.placement_repair = Some(placement_repair);
        self
    }

    #[must_use]
    pub fn with_placement_rebalance(
        mut self,
        planner: Arc<PlacementRebalancePlanner>,
        interval_ms: u64,
    ) -> Self {
        self.placement_rebalance = Some(planner);
        self.rebalance_interval_ms = interval_ms;
        self
    }

    #[must_use]
    pub fn has_any_checker(&self) -> bool {
        self.conversion.is_some()
            || self.compaction.is_some()
            || self.repair.is_some()
            || self.placement_repair.is_some()
            || self.placement_rebalance.is_some()
    }

    /// Execute one bounded scan pass and dispatch every fetched chunk across
    /// all registered checkers.
    pub async fn scan_once(&self, now_ms: u64) -> Result<MaintenanceScanStats, String> {
        let start_after = self.scan_cursor.load_full();
        let chunks = self
            .lifecycle
            .list_chunks(start_after.as_deref(), self.batch_size)
            .await
            .map_err(|err| err.to_string())?;
        if chunks.is_empty() {
            self.scan_cursor.store(None);
            return Ok(MaintenanceScanStats::default());
        }
        if chunks.len() < usize::try_from(self.batch_size).unwrap_or(usize::MAX) {
            self.scan_cursor.store(None);
        } else if let Some(last) = chunks.last().and_then(|chunk| chunk.id) {
            self.scan_cursor.store(Some(Arc::new(last)));
        }

        let mut stats = MaintenanceScanStats {
            chunks_scanned: u64::try_from(chunks.len()).unwrap_or(u64::MAX),
            ..MaintenanceScanStats::default()
        };
        for chunk in &chunks {
            if let Some(repair) = &self.repair {
                match repair.admit_chunk(chunk, now_ms).await {
                    Ok(admitted) => stats.repair_admitted = stats.repair_admitted.saturating_add(admitted),
                    Err(err) => warn!(chunk_id = ?chunk.id, %err, "unified scan repair admission failed"),
                }
            }
            if let Some(placement_repair) = &self.placement_repair {
                match placement_repair.admit_chunk(chunk, now_ms).await {
                    Ok(admitted) => {
                        stats.placement_repair_admitted =
                            stats.placement_repair_admitted.saturating_add(admitted);
                    }
                    Err(err) => {
                        warn!(chunk_id = ?chunk.id, %err, "unified scan placement repair admission failed");
                    }
                }
            }
            if let Some(conversion) = &self.conversion {
                match conversion.admit_configured_chunk(chunk, false, now_ms).await {
                    Ok(true) => stats.conversion_admitted = stats.conversion_admitted.saturating_add(1),
                    Ok(false) => {}
                    Err(err) => {
                        warn!(chunk_id = ?chunk.id, %err, "unified scan mirror-to-EC admission failed");
                    }
                }
            }
            if let Some(compaction) = &self.compaction {
                match compaction.admit_chunk(chunk, now_ms).await {
                    Ok(true) => stats.compaction_admitted = stats.compaction_admitted.saturating_add(1),
                    Ok(false) => {}
                    Err(err) => {
                        warn!(chunk_id = ?chunk.id, %err, "unified scan compaction admission failed");
                    }
                }
            }
        }
        if let Some(rebalance) = &self.placement_rebalance {
            let last = self.last_rebalance_ms.load(Ordering::Acquire);
            let due = last == 0 || now_ms.saturating_sub(last) >= self.rebalance_interval_ms;
            if due {
                match rebalance.plan_batch(&chunks, now_ms).await {
                    Ok(moves) => {
                        if moves > 0 {
                            self.last_rebalance_ms.store(now_ms.max(1), Ordering::Release);
                        }
                        stats.rebalance_moves = u64::from(moves);
                    }
                    Err(err) => warn!(%err, "unified scan placement rebalance failed"),
                }
            }
        }
        Ok(stats)
    }
}
