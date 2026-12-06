// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! WAL GC worker (P2 W14).
//!
//! Periodically unlinks segments whose records are all below the GC watermark.
//! Segment-granular: a whole segment is unlinked only when every record in it
//! has `slot < gc_slot`. Uses the segment index footer slot ranges.

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tracing::{debug, info, info_span, warn, Instrument};

use super::wal_engine::WalEngine;

/// Spawn the GC worker background task.
///
/// `safe_slot` is called once per tick to fetch the current group safe-slot
/// (`crate::cluster::group::PxGroup::group_safe_slot`, or `u64::MAX` if the
/// caller has no such notion and wants `snapshot_slot` alone to gate GC) —
/// kept as a callback rather than a fixed value so callers whose safe-slot
/// advances over a long-lived worker's lifetime (i.e. every real caller)
/// don't have to restart the worker to pick up a new value.
///
/// The task runs until `cancel` is set to true or the `WalEngine` is dropped.
#[allow(dead_code)]
pub(crate) fn spawn_gc_worker(
    wal: Arc<WalEngine>,
    gc_tick: Duration,
    cancel: Arc<AtomicBool>,
    safe_slot: impl Fn() -> u64 + Send + Sync + 'static,
) -> tokio::task::JoinHandle<()> {
    let group_id = wal.group_id();
    tokio::spawn(gc_loop(wal, gc_tick, cancel, safe_slot).instrument(info_span!("wal_gc", g = group_id)))
}

#[allow(dead_code)]
async fn gc_loop(
    wal: Arc<WalEngine>,
    gc_tick: Duration,
    cancel: Arc<AtomicBool>,
    safe_slot: impl Fn() -> u64,
) {
    loop {
        tokio::time::sleep(gc_tick).await;
        if cancel.load(Ordering::Acquire) {
            info!("gc worker shutting down");
            return;
        }
        if let Err(e) = run_gc_pass(&wal, safe_slot()).await {
            warn!(error = %e, "gc pass failed");
        }
    }
}

/// GC watermark source. The caller provides the current `safe_slot`.
///
/// `gc_slot = min(safe_slot, snapshot_slot)`. The `snapshot_slot` comes from
/// the `WalEngine` snapshot state (set by the group when a snapshot is taken).
#[must_use]
pub(crate) fn compute_gc_slot(safe_slot: u64, snapshot_slot: u64) -> u64 {
    safe_slot.min(snapshot_slot)
}

/// Run one GC pass: unlink segments fully below `gc_slot`.
///
/// The GC watermark is `min(safe_slot, snapshot_slot)`, where `safe_slot` is
/// the highest slot that is known to be contiguously applied *everywhere it
/// might still be needed* (see
/// `crate::cluster::group::PxGroup::group_safe_slot`) and `snapshot_slot` is the latest
/// snapshot slot from the `WalEngine` state. Pass `u64::MAX` for `safe_slot`
/// to let `snapshot_slot` alone gate GC (e.g. a caller with no group-wide
/// safe-slot notion).
///
/// # Errors
/// Returns IO error if segment files cannot be unlinked.
pub async fn run_gc_pass(wal: &WalEngine, safe_slot: u64) -> io::Result<usize> {
    let snapshot_slot = wal.snapshot_slot();
    let gc_slot = compute_gc_slot(safe_slot, snapshot_slot);
    run_gc_with_watermark(wal, gc_slot).await
}

/// Run one GC pass with an explicit `gc_slot` watermark.
///
/// # Errors
/// Returns IO error if segment files cannot be unlinked.
pub async fn run_gc_with_watermark(wal: &WalEngine, gc_slot: u64) -> io::Result<usize> {
    if gc_slot == 0 {
        return Ok(0);
    }

    let backend = wal.backend();
    let mut unlinked = 0usize;
    let disk_paths = wal.disk_group_paths();

    // Slot progress cannot replace election durability. Keep one segment proving
    // the highest term and one carrying the latest vote, including mixed segments.
    let segments = wal.index().segments_snapshot();
    let term_segment = segments
        .iter()
        .max_by_key(|meta| (meta.max_term, meta.segment_id))
        .map(|meta| meta.segment_id);
    let vote_segment = segments
        .iter()
        .filter_map(|meta| meta.vote_term.map(|term| (term, meta.segment_id)))
        .max()
        .map(|(_, id)| id);
    let eligible: Vec<(u64, usize, std::path::PathBuf)> = segments
        .iter()
        // A sealed segment without records holds nothing to retain.
        .filter(|meta| meta.record_count == 0 || (meta.max_slot > 0 && meta.max_slot < gc_slot))
        .filter(|meta| Some(meta.segment_id) != term_segment && Some(meta.segment_id) != vote_segment)
        .map(|meta| {
            let dir = &disk_paths[meta.disk_idx];
            let filename = format!("seg-{:07}.ck", meta.segment_id);
            let path = dir.join(filename);
            (meta.segment_id, meta.disk_idx, path)
        })
        .collect();

    #[cfg(unix)]
    if let super::IoBackend::LocalVolumes(set) = backend.as_ref() {
        use super::local_volume::GcRelease;
        // Removing the durable binding is the commit. Busy readers keep their
        // own segment; other eligible segments can still be returned to the pool.
        let now = super::record::write_time_debug_ms();
        let mut retired = vec![Vec::new(); disk_paths.len()];
        let mut failure = None;
        for (id, disk, _) in eligible {
            match super::block_backend::blocking_io(|| {
                set.release_for_gc(&disk_paths[disk], id, now, wal.min_retention_ms())
            }) {
                Ok(GcRelease::Busy) => continue,
                Ok(GcRelease::Released) => unlinked += 1,
                Ok(GcRelease::Absent) => {}
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            }
            wal.index().remove_segment(disk, id);
            retired[disk].push(id);
        }
        for (disk, ids) in retired.into_iter().enumerate() {
            if !ids.is_empty() {
                wal.notify_unlinked(disk, ids);
            }
        }
        return failure.map_or(Ok(unlinked), Err);
    }

    // Record the removal in each disk's segment metadata before any file
    // goes away: a sealed segment whose file is missing without that record
    // is a lost segment at the next replay.
    for disk in 0..disk_paths.len() {
        let ids: Vec<u64> = eligible
            .iter()
            .filter(|(_, disk_idx, _)| *disk_idx == disk)
            .map(|(seg_id, _, _)| *seg_id)
            .collect();
        if ids.is_empty() {
            continue;
        }
        if let Err(e) = wal.record_removed(disk, ids.clone()).await {
            warn!(g = wal.group_id(), disk, error = %e, "gc: failed to record segment removal");
            continue;
        }
        let mut gone = Vec::with_capacity(ids.len());
        for (seg_id, disk_idx, path) in eligible.iter().filter(|(_, disk_idx, _)| *disk_idx == disk) {
            match backend.unlink(path).await {
                Ok(()) => {
                    wal.index().remove_segment(*disk_idx, *seg_id);
                    unlinked += 1;
                    gone.push(*seg_id);
                    debug!(g = wal.group_id(), segment_id = seg_id, "gc: unlinked segment");
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    // Already gone — clean up index.
                    wal.index().remove_segment(*disk_idx, *seg_id);
                    gone.push(*seg_id);
                }
                Err(e) => {
                    // The removal is recorded: the segment is no longer
                    // replayed and the next start finishes the unlink.
                    wal.index().remove_segment(*disk_idx, *seg_id);
                    warn!(
                        g = wal.group_id(),
                        segment_id = seg_id,
                        error = %e,
                        "gc: failed to unlink segment"
                    );
                }
            }
        }
        wal.notify_unlinked(disk, gone);
    }

    if unlinked > 0 {
        debug!(g = wal.group_id(), unlinked, gc_slot, "gc pass complete");
    }

    Ok(unlinked)
}
