// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Independent lifecycle and task execution runtimes for each maintenance domain.

use super::scanner::ChunkMaintenanceScanner;
use super::{unix_time_ms, RuntimeContext};
use crate::compaction::CompactionCoordinator;
use crate::conversion::ConversionCoordinator;
use crate::lifecycle::LifecycleHandler;
use crate::placement_rebalance::PlacementRebalancePlanner;
use crate::placement_repair::PlacementRepairCoordinator;
use crate::repair::RepairCoordinator;
use crowdb_protocol::chunk_domain::ChunkDomain;
use std::sync::Arc;
use std::time::Duration;
use tracing::{info, warn};

impl RuntimeContext {
    pub(super) fn start_reservation_workers(
        &self,
        handler: &Arc<LifecycleHandler>,
        conversion: &Arc<ConversionCoordinator>,
    ) -> Vec<tokio::task::JoinHandle<()>> {
        let Self {
            config,
            range_guard,
            stop_rx,
            ..
        } = self.clone();
        let reservation_reconcile_handle = {
            let conversion = Arc::clone(conversion);
            let authority = Arc::clone(&range_guard);
            let mut stop = stop_rx.clone();
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(1));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        _ = ticker.tick() => {
                            match authority.capture().scope(conversion.reconcile_reservations(256, unix_time_ms())).await {
                                Ok(reconciled) if reconciled > 0 => {
                                    info!(reconciled, "expired strip reservations reconciled");
                                }
                                Ok(_) => {}
                                Err(error) => warn!(%error, "strip reservation reconciliation failed"),
                            }
                        }
                        changed = stop.changed() => {
                            if changed.is_err() || *stop.borrow() {
                                return;
                            }
                        }
                    }
                }
            })
        };
        let reservation_admission_handle = {
            let handler = Arc::clone(handler);
            let range_guard = Arc::clone(&range_guard);
            let mut stop = stop_rx.clone();
            let interval = Duration::from_secs(config.reservation.scan_interval_secs);
            let max_blocks = config.reservation.max_blocks;
            let max_bytes = config.reservation.max_bytes;
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(interval);
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        _ = ticker.tick() => {
                            handler.update_reservation_limits(
                                range_guard.quota_share(max_blocks) / 2,
                                range_guard.quota_share(max_bytes) / 2,
                            );
                        }
                        changed = stop.changed() => {
                            if changed.is_err() || *stop.borrow() {
                                return;
                            }
                        }
                    }
                }
            })
        };
        vec![reservation_reconcile_handle, reservation_admission_handle]
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn start_maintenance_scanner(
        &self,
        domain: ChunkDomain,
        handler: &Arc<LifecycleHandler>,
        conversion: &Arc<ConversionCoordinator>,
        compaction: Option<&Arc<CompactionCoordinator>>,
        repair: &Arc<RepairCoordinator>,
        placement_repair: &Arc<PlacementRepairCoordinator>,
    ) -> Option<tokio::task::JoinHandle<()>> {
        let Self {
            config,
            pool,
            range_guard,
            stop_rx,
            ..
        } = self.clone();
        let mut scanner =
            ChunkMaintenanceScanner::new(Arc::clone(handler), config.maintenance_scan.batch_size);

        if config.repair.enabled {
            scanner = scanner.with_repair(Arc::clone(repair));
        }
        if config.placement_repair.enabled {
            scanner = scanner.with_placement_repair(Arc::clone(placement_repair));
        }
        if config.placement_rebalance.enabled {
            let planner = Arc::new(PlacementRebalancePlanner::new(
                Arc::clone(handler),
                Arc::clone(&pool),
                config.placement_rebalance.clone(),
            ));
            scanner = scanner.with_placement_rebalance(
                planner,
                config
                    .placement_rebalance
                    .scan_interval_secs
                    .saturating_mul(1_000),
            );
        }
        if domain == ChunkDomain::UserData && config.conversion.enabled {
            scanner = scanner.with_conversion(Arc::clone(conversion));
        }
        if let Some(compaction) =
            compaction.filter(|_| domain == ChunkDomain::UserData && config.compaction.enabled)
        {
            scanner = scanner.with_compaction(Arc::clone(compaction));
        }
        if !scanner.has_any_checker() {
            return None;
        }
        let interval = Duration::from_secs(config.maintenance_scan.interval_secs.max(1));
        let authority = Arc::clone(&range_guard);
        let mut stop = stop_rx.clone();
        Some(tokio::spawn(async move {
            loop {
                if *stop.borrow() {
                    return;
                }
                match authority.capture().scope(scanner.scan_once(unix_time_ms())).await {
                    Ok(stats)
                        if stats.conversion_admitted > 0
                            || stats.compaction_admitted > 0
                            || stats.repair_admitted > 0
                            || stats.placement_repair_admitted > 0
                            || stats.rebalance_moves > 0 =>
                    {
                        info!(
                            ?domain,
                            chunks = stats.chunks_scanned,
                            conversion = stats.conversion_admitted,
                            compaction = stats.compaction_admitted,
                            repair = stats.repair_admitted,
                            placement_repair = stats.placement_repair_admitted,
                            rebalance = stats.rebalance_moves,
                            "unified chunk maintenance scan admitted work"
                        );
                    }
                    Ok(_) => {}
                    Err(error) => warn!(?domain, %error, "unified chunk maintenance scan failed"),
                }
                tokio::select! {
                    () = tokio::time::sleep(interval) => {}
                    changed = stop.changed() => {
                        if changed.is_err() || *stop.borrow() {
                            return;
                        }
                    }
                }
            }
        }))
    }
}
