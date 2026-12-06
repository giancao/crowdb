// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Per-pipeline dedicated writer task (W3).
//!
//! Each pipeline has one long-running async task that owns the active
//! `WalSegment` exclusively. Append callers use one command queue: each
//! append carries an encoded record and an ack. The writer drains
//! queued records in a batch, writes them to the segment in one `pwrite`,
//! issues a single `fdatasync`, then resolves every pending ack.
//!
//! ## Scheduling
//!
//! The writer parks on `timeout(watchdog, rx.recv())` when idle. On wake it
//! drains all ready records with `try_recv`, then flushes once and acks the
//! whole batch. The watchdog (`wal_flush_watchdog_ms`, default 100 ms) is a
//! safety-net timer that fires periodically while idle to drain any queued
//! record in case of a missed wake — the idle wakeup does a `try_recv` and
//! re-parks if nothing is queued (no I/O, ~10 wakeups/s at the default).
//!
//! ## Durability contract
//!
//! An ack resolves `Ok` only after the covering `fdatasync` succeeds. A
//! batch whose write or flush fails is written again in a new segment, up
//! to [`WRITE_RETRIES`] times: the segment it failed in is sealed at what it
//! held before the batch and takes no more, so a transient error of the
//! system does not fail the write at once. When the retries are spent the
//! writer marks the WAL failed, fails all batched acks, drains and fails
//! remaining queued records, then exits.
//!
//! ## Segment metadata
//!
//! The writer also owns its disk's segment metadata file: it appends a
//! sealed entry when it seals a segment, and applies GC's removals. Nothing
//! else writes that file, so it needs no lock.

use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use arc_swap::ArcSwapOption;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{timeout, Instant};
use tracing::{debug, error, trace, warn};

use crate::metrics::{Bandwidth, LatencySummary};
use crate::paxos::roles::SlotIndex;
use crate::paxos::PxGroupId;

use super::index::{SegmentMeta, ShardedSegmentIndex, SlotLocation};
use super::record::{write_time_debug_ms, RecordFrame, SegmentEpoch, WALRecord};
use super::scan::ActiveTail;
use super::segment::WalSegment;
use super::segment_meta::{SealedEntry, SegmentMetaWriter};
use super::IoBackend;

/// Encoded record ready for the writer: a zero-copy frame that retains the
/// original payload owners.
pub(crate) struct EncodedRecord(RecordFrame);

impl EncodedRecord {
    pub fn encode(record: &WALRecord) -> Self {
        Self(record.encode_frame())
    }

    /// Total on-disk byte length.
    #[must_use]
    pub fn total_len(&self) -> usize {
        self.0.total_len()
    }

    fn io_slice_count(&self) -> usize {
        self.0.io_slice_count()
    }

    /// Bind the record to the segment and offset it is about to be written
    /// at, at the writer's time.
    fn place(&mut self, epoch: SegmentEpoch, offset: u64, write_time_debug_ms: u64) {
        self.0.place(epoch, offset, write_time_debug_ms);
    }

    /// Append this record's slices to `slices` for a vectored write.
    pub fn append_io_slices<'a>(&'a self, slices: &mut Vec<std::io::IoSlice<'a>>) {
        self.0.append_io_slices(slices);
    }
}

/// A pending write request queued by an append caller.
pub(crate) struct PendingWrite {
    /// Already-encoded record.
    pub encoded: EncodedRecord,
    /// Slot index for index update (0 = metadata record, not indexed).
    pub slot: SlotIndex,
    pub term: u64,
    /// The voted node when this is a vote record.
    pub vote: Option<u64>,
    pub ack: oneshot::Sender<io::Result<SlotLocation>>,
}

/// Acknowledgment sender for Seal/Flush commands.
type WriterAck = oneshot::Sender<io::Result<()>>;

/// Commands sent to the writer task.
pub(crate) enum WriterCommand {
    /// A pending write from an append caller.
    Write(PendingWrite),
    /// Seal the active segment and open a new one. The oneshot is resolved
    /// after the seal is durable.
    Seal { ack: oneshot::Sender<io::Result<()>> },
    /// Durably flush the active segment (real `fsync`/`sync_all`). Used
    /// during shutdown to persist data even when `node.wal_skip_fsync` is set.
    /// Does NOT seal or rotate the segment.
    Flush { ack: oneshot::Sender<io::Result<()>> },
    /// GC is about to unlink these sealed segments of this disk. The oneshot
    /// is resolved after their removal is durable in the segment metadata.
    Remove {
        segment_ids: Vec<u64>,
        ack: oneshot::Sender<io::Result<()>>,
    },
    /// The files of these removed segments are gone.
    Unlinked { segment_ids: Vec<u64> },
}

/// How often a batch whose write or flush failed is written again, each time
/// in a new segment, before the writer fails.
pub const WRITE_RETRIES: u32 = 3;

/// Spawn the writer task for one pipeline. Returns the command sender.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_pipeline_writer(
    pipeline_idx: usize,
    backend: Arc<IoBackend>,
    pipeline_path: std::path::PathBuf,
    group_id: PxGroupId,
    next_segment_id: Arc<AtomicU64>,
    segment_size: u64,
    watchdog: Duration,
    batch_bytes: usize,
    failed: Arc<AtomicBool>,
    index: Arc<ShardedSegmentIndex>,
    flush_count: Arc<AtomicU64>,
    records_flushed: Arc<AtomicU64>,
    watchdog_wakeups: Arc<AtomicU64>,
    skip_fsync: bool,
    fsync_summary: Arc<OnceLock<Arc<LatencySummary>>>,
    write_bandwidth: Arc<OnceLock<Arc<Bandwidth>>>,
    pending_entries: Vec<SealedEntry>,
    active_tail: Arc<ArcSwapOption<ActiveTail>>,
) -> (mpsc::UnboundedSender<WriterCommand>, tokio::task::JoinHandle<()>) {
    let (tx, rx) = mpsc::unbounded_channel::<WriterCommand>();
    let jh = tokio::spawn(pipeline_writer_loop(
        rx,
        pipeline_idx,
        backend,
        pipeline_path,
        group_id,
        next_segment_id,
        segment_size,
        watchdog,
        batch_bytes,
        failed,
        index,
        flush_count,
        records_flushed,
        watchdog_wakeups,
        skip_fsync,
        fsync_summary,
        write_bandwidth,
        pending_entries,
        active_tail,
    ));
    (tx, jh)
}

#[allow(clippy::too_many_arguments)]
async fn pipeline_writer_loop(
    mut rx: mpsc::UnboundedReceiver<WriterCommand>,
    pipeline_idx: usize,
    backend: Arc<IoBackend>,
    pipeline_path: std::path::PathBuf,
    group_id: PxGroupId,
    next_segment_id: Arc<AtomicU64>,
    segment_size: u64,
    watchdog: Duration,
    batch_bytes: usize,
    failed: Arc<AtomicBool>,
    index: Arc<ShardedSegmentIndex>,
    flush_count: Arc<AtomicU64>,
    records_flushed: Arc<AtomicU64>,
    watchdog_wakeups: Arc<AtomicU64>,
    skip_fsync: bool,
    fsync_summary: Arc<OnceLock<Arc<LatencySummary>>>,
    write_bandwidth: Arc<OnceLock<Arc<Bandwidth>>>,
    pending_entries: Vec<SealedEntry>,
    active_tail: Arc<ArcSwapOption<ActiveTail>>,
) {
    // Reusable per-batch buffers — declared outside the loop so their
    // allocations persist across wake cycles (no per-batch malloc/free).
    let mut batch: Vec<PendingWrite> = Vec::new();
    let mut offsets: Vec<u64> = Vec::new();

    // Give the segments replay found without a metadata entry their seal
    // length, then create the initial active segment. A sealed segment is
    // never written again.
    let opened = async {
        let mut meta = SegmentMetaWriter::open(backend.clone(), &pipeline_path, group_id).await?;
        meta.seal(&pending_entries).await?;
        let segment = create_segment(&backend, &pipeline_path, &next_segment_id, group_id).await?;
        Ok::<_, io::Error>((meta, segment))
    }
    .await;
    let (mut meta, mut segment) = match opened {
        Ok(opened) => opened,
        Err(e) => {
            failed.store(true, Ordering::Release);
            error!(pipeline_idx, error = %e, "failed to create initial WAL segment");
            drain_and_fail_all(&mut rx).await;
            return;
        }
    };

    loop {
        let Some(cmd) = recv_command(
            &mut rx,
            watchdog,
            &mut segment,
            &mut meta,
            &index,
            pipeline_idx,
            &watchdog_wakeups,
        )
        .await
        else {
            return;
        };

        match cmd {
            WriterCommand::Seal { ack } => {
                if !handle_seal_command(
                    &mut segment,
                    &mut meta,
                    ack,
                    &mut rx,
                    &backend,
                    &pipeline_path,
                    &next_segment_id,
                    group_id,
                    &index,
                    pipeline_idx,
                    &failed,
                )
                .await
                {
                    return;
                }
            }
            WriterCommand::Write(first) => {
                if !handle_write_command(
                    first,
                    &mut batch,
                    &mut offsets,
                    &mut segment,
                    &mut meta,
                    &mut rx,
                    &backend,
                    &pipeline_path,
                    group_id,
                    &next_segment_id,
                    segment_size,
                    batch_bytes,
                    skip_fsync,
                    &fsync_summary,
                    &write_bandwidth,
                    &index,
                    pipeline_idx,
                    &flush_count,
                    &records_flushed,
                    &failed,
                    &active_tail,
                )
                .await
                {
                    return;
                }
            }
            WriterCommand::Flush { ack } => {
                // Drain any pending writes first, then do a real fsync
                // on the active segment. This is the shutdown path —
                // always durable, regardless of node.wal_skip_fsync.
                let result = segment.flush().await;
                if result.is_err() {
                    failed.store(true, Ordering::Release);
                }
                let _ = ack.send(result);
            }
            command @ (WriterCommand::Remove { .. } | WriterCommand::Unlinked { .. }) => {
                handle_meta_command(&mut meta, command, pipeline_idx).await;
            }
        }
    }
}

/// Durably flush the active segment once for each pending Flush command.
async fn resolve_flush_acks(segment: &WalSegment, acks: Vec<WriterAck>, failed: &AtomicBool) {
    for ack in acks {
        let result = segment.flush().await;
        if result.is_err() {
            failed.store(true, Ordering::Release);
        }
        let _ = ack.send(result);
    }
}

/// Apply a GC command to the segment metadata file.
async fn handle_meta_command(meta: &mut SegmentMetaWriter, command: WriterCommand, pipeline_idx: usize) {
    match command {
        WriterCommand::Remove { segment_ids, ack } => {
            let _ = ack.send(meta.remove(&segment_ids).await);
        }
        WriterCommand::Unlinked { segment_ids } => {
            // The entries stay until a later rewrite if this one fails.
            if let Err(error) = meta.unlinked(&segment_ids).await {
                warn!(pipeline_idx, %error, "segment metadata rewrite failed");
            }
        }
        WriterCommand::Write(_) | WriterCommand::Seal { .. } | WriterCommand::Flush { .. } => {}
    }
}

/// Seal the segment and record its seal length. The segment is registered as
/// sealed only after its metadata entry is durable.
async fn seal_segment(
    segment: &mut WalSegment,
    meta: &mut SegmentMetaWriter,
    index: &ShardedSegmentIndex,
    pipeline_idx: usize,
) -> io::Result<()> {
    segment.seal().await?;
    meta.seal(&[segment.sealed_entry()]).await?;
    register_sealed(index, segment, pipeline_idx);
    Ok(())
}

fn allocator_refused(error: &io::Error) -> bool {
    #[cfg(unix)]
    {
        crowdb_common::local_disk::allocation_refused(error)
    }
    #[cfg(not(unix))]
    {
        let _ = error;
        false
    }
}

/// Process a Write command: batch-drain, write, fsync, index, rotate, ack.
/// Returns `false` if a fatal error occurred and the writer loop should exit.
#[allow(clippy::too_many_arguments)]
async fn handle_write_command(
    first: PendingWrite,
    batch: &mut Vec<PendingWrite>,
    offsets: &mut Vec<u64>,
    segment: &mut WalSegment,
    meta: &mut SegmentMetaWriter,
    rx: &mut mpsc::UnboundedReceiver<WriterCommand>,
    backend: &Arc<IoBackend>,
    pipeline_path: &std::path::Path,
    group_id: PxGroupId,
    next_segment_id: &Arc<AtomicU64>,
    segment_size: u64,
    batch_bytes: usize,
    skip_fsync: bool,
    fsync_summary: &OnceLock<Arc<LatencySummary>>,
    write_bandwidth: &OnceLock<Arc<Bandwidth>>,
    index: &Arc<ShardedSegmentIndex>,
    pipeline_idx: usize,
    flush_count: &Arc<AtomicU64>,
    records_flushed: &Arc<AtomicU64>,
    failed: &Arc<AtomicBool>,
    active_tail: &ArcSwapOption<ActiveTail>,
) -> bool {
    batch.clear();
    batch.push(first);
    let mut batch_bytes_acc = batch[0].encoded.total_len();
    let (mut pending_seal_acks, pending_flush_acks, deferred) =
        drain_pending_commands(rx, batch, &mut batch_bytes_acc, batch_bytes);

    // A MemBlock segment already owns its normal capacity. Rotate before a
    // batch would grow it. An oversized batch can fill a fresh segment.
    let rotate_first = segment.is_sealed()
        || (backend.fixed_segment_capacity()
            && segment.record_count != 0
            && batch_bytes_acc as u64 > segment_size.saturating_sub(segment.len()));

    let write_result = write_batch_with_retries(
        segment,
        batch,
        offsets,
        rotate_first,
        meta,
        backend,
        pipeline_path,
        next_segment_id,
        group_id,
        index,
        pipeline_idx,
        skip_fsync,
        fsync_summary,
        write_bandwidth,
    )
    .await;

    // The segment the batch is in, before a full one rotates.
    let segment_id = segment.segment_id;

    match write_result {
        Ok(()) => {
            flush_count.fetch_add(1, Ordering::Relaxed);
            records_flushed.fetch_add(batch.len() as u64, Ordering::Relaxed);
            update_index_for_batch(index, batch, offsets, pipeline_idx, segment_id);

            if segment.is_full(segment_size) {
                if let Err(e) = rotate_segment(
                    segment,
                    meta,
                    backend,
                    pipeline_path,
                    next_segment_id,
                    group_id,
                    index,
                    pipeline_idx,
                )
                .await
                {
                    // A full seal stream leaves the durable batch on its current binding.
                    // Retry the seal before the next write, after GC can run.
                    if !allocator_refused(&e) {
                        failed.store(true, Ordering::Release);
                        fail_batch(batch, &e);
                        drain_and_fail_all(rx).await;
                        return false;
                    }
                }
            }

            // Before the acks: a reader of history that learns of these
            // records finds them below the written length it takes.
            publish_active_tail(active_tail, segment, pipeline_idx);
            resolve_batch_acks(batch, offsets, pipeline_idx, segment_id);

            if !process_pending_seal_acks(
                segment,
                meta,
                &mut pending_seal_acks,
                rx,
                backend,
                pipeline_path,
                next_segment_id,
                group_id,
                index,
                pipeline_idx,
                failed,
            )
            .await
            {
                for ack in pending_flush_acks {
                    let _ = ack.send(Err(io::Error::other("WAL disk failed")));
                }
                return false;
            }
        }
        Err(e) if allocator_refused(&e) => {
            // Allocation precedes data writes. Reject this batch and keep the
            // pipeline available to retire segments under its existing watermark.
            fail_batch(batch, &e);
            for ack in pending_seal_acks {
                let _ = ack.send(Err(io::Error::new(e.kind(), e.to_string())));
            }
        }
        Err(e) => {
            // Dropping a deferred GC command fails its ack.
            failed.store(true, Ordering::Release);
            fail_batch(batch, &e);
            drain_and_fail_all(rx).await;
            return false;
        }
    }
    resolve_flush_acks(segment, pending_flush_acks, failed).await;
    if let Some(command) = deferred {
        handle_meta_command(meta, command, pipeline_idx).await;
    }
    true
}

/// Park until a command arrives or the watchdog fires. Returns `None` when
/// the channel is closed (engine dropped), after sealing and flushing. On a
/// watchdog wakeup with no queued command, re-parks and waits again.
async fn recv_command(
    rx: &mut mpsc::UnboundedReceiver<WriterCommand>,
    watchdog: Duration,
    segment: &mut WalSegment,
    meta: &mut SegmentMetaWriter,
    index: &Arc<ShardedSegmentIndex>,
    pipeline_idx: usize,
    watchdog_wakeups: &Arc<AtomicU64>,
) -> Option<WriterCommand> {
    loop {
        match timeout(watchdog, rx.recv()).await {
            Ok(Some(cmd)) => return Some(cmd),
            Ok(None) => {
                let _ = seal_segment(segment, meta, index, pipeline_idx).await;
                let _ = segment.flush().await;
                return None;
            }
            Err(_) => {
                watchdog_wakeups.fetch_add(1, Ordering::Relaxed);
                if let Ok(cmd) = rx.try_recv() {
                    return Some(cmd);
                }
            }
        }
    }
}

/// Handle a Seal command: seal the current segment, register it, open a new
/// one, and resolve the ack. Returns `false` if a fatal error occurred.
#[allow(clippy::too_many_arguments)]
async fn handle_seal_command(
    segment: &mut WalSegment,
    meta: &mut SegmentMetaWriter,
    ack: oneshot::Sender<io::Result<()>>,
    rx: &mut mpsc::UnboundedReceiver<WriterCommand>,
    backend: &Arc<IoBackend>,
    pipeline_path: &std::path::Path,
    next_segment_id: &Arc<AtomicU64>,
    group_id: PxGroupId,
    index: &Arc<ShardedSegmentIndex>,
    pipeline_idx: usize,
    failed: &Arc<AtomicBool>,
) -> bool {
    let result = seal_segment(segment, meta, index, pipeline_idx).await;
    if result.as_ref().is_err_and(|e| !allocator_refused(e)) {
        failed.store(true, Ordering::Release);
    }
    if result.is_ok() {
        match create_segment(backend, pipeline_path, next_segment_id, group_id).await {
            Ok(new_seg) => *segment = new_seg,
            Err(e) => {
                failed.store(true, Ordering::Release);
                error!(pipeline_idx, error = %e, "failed to create new segment after seal");
                let _ = ack.send(Err(e));
                drain_and_fail_all(rx).await;
                return false;
            }
        }
    }
    let _ = ack.send(result);
    true
}

/// Drain all commands already queued in the channel, accumulating writes into
/// `batch` and collecting any seal/flush acks. Returns the pending seal and
/// flush acks and a GC command that must be processed after the batch is
/// flushed. At most one of the three is present (the first command that is
/// not a write causes a break).
fn drain_pending_commands(
    rx: &mut mpsc::UnboundedReceiver<WriterCommand>,
    batch: &mut Vec<PendingWrite>,
    batch_bytes_acc: &mut usize,
    batch_bytes: usize,
) -> (Vec<WriterAck>, Vec<WriterAck>, Option<WriterCommand>) {
    let mut pending_seal_acks: Vec<WriterAck> = Vec::new();
    let mut pending_flush_acks: Vec<WriterAck> = Vec::new();
    let mut deferred = None;
    loop {
        match rx.try_recv() {
            Ok(WriterCommand::Write(req)) => {
                *batch_bytes_acc += req.encoded.total_len();
                batch.push(req);
                if *batch_bytes_acc >= batch_bytes {
                    break;
                }
            }
            Ok(WriterCommand::Seal { ack }) => {
                pending_seal_acks.push(ack);
                break;
            }
            Ok(WriterCommand::Flush { ack }) => {
                pending_flush_acks.push(ack);
                break;
            }
            Ok(command @ (WriterCommand::Remove { .. } | WriterCommand::Unlinked { .. })) => {
                deferred = Some(command);
                break;
            }
            Err(_) => break,
        }
    }
    (pending_seal_acks, pending_flush_acks, deferred)
}

/// Insert index entries for every non-metadata record in the batch.
fn update_index_for_batch(
    index: &Arc<ShardedSegmentIndex>,
    batch: &[PendingWrite],
    offsets: &[u64],
    pipeline_idx: usize,
    segment_id: u64,
) {
    for (i, req) in batch.iter().enumerate() {
        if req.slot != 0 {
            index.insert(
                pipeline_idx,
                req.slot,
                SlotLocation {
                    disk_idx: pipeline_idx,
                    segment_id,
                    file_offset: offsets[i],
                },
            );
        }
    }
}

/// Seal the current segment, register it, and open the next segment.
/// Returns `Err` if sealing or creating the new segment fails.
#[allow(clippy::too_many_arguments)]
async fn rotate_segment(
    segment: &mut WalSegment,
    meta: &mut SegmentMetaWriter,
    backend: &Arc<IoBackend>,
    pipeline_path: &std::path::Path,
    next_segment_id: &Arc<AtomicU64>,
    group_id: PxGroupId,
    index: &Arc<ShardedSegmentIndex>,
    pipeline_idx: usize,
) -> io::Result<()> {
    seal_segment(segment, meta, index, pipeline_idx).await?;
    *segment = create_segment(backend, pipeline_path, next_segment_id, group_id).await?;
    Ok(())
}

/// Write a batch and make it durable, in the next segment when
/// `rotate_first` says the current one has no room for it. A try that fails
/// leaves its segment, and the batch is written again in a new one,
/// [`WRITE_RETRIES`] times at most.
#[allow(clippy::too_many_arguments)]
async fn write_batch_with_retries(
    segment: &mut WalSegment,
    batch: &mut [PendingWrite],
    offsets: &mut Vec<u64>,
    rotate_first: bool,
    meta: &mut SegmentMetaWriter,
    backend: &Arc<IoBackend>,
    pipeline_path: &std::path::Path,
    next_segment_id: &Arc<AtomicU64>,
    group_id: PxGroupId,
    index: &Arc<ShardedSegmentIndex>,
    pipeline_idx: usize,
    skip_fsync: bool,
    fsync_summary: &OnceLock<Arc<LatencySummary>>,
    write_bandwidth: &OnceLock<Arc<Bandwidth>>,
) -> io::Result<()> {
    if rotate_first {
        rotate_segment(
            segment,
            meta,
            backend,
            pipeline_path,
            next_segment_id,
            group_id,
            index,
            pipeline_idx,
        )
        .await?;
    }
    let mut retries = 0;
    loop {
        let acknowledged_len = segment.len();
        let error = match write_batch(
            segment,
            batch,
            offsets,
            skip_fsync,
            fsync_summary,
            write_bandwidth,
        )
        .await
        {
            Ok(()) => return Ok(()),
            Err(error) => error,
        };
        if allocator_refused(&error) || retries == WRITE_RETRIES {
            return Err(error);
        }
        retries += 1;
        warn!(
            pipeline_idx,
            segment_id = segment.segment_id,
            retries,
            %error,
            "WAL write failed; the batch is written again in a new segment"
        );
        abandon_segment(
            segment,
            acknowledged_len,
            meta,
            backend,
            pipeline_path,
            next_segment_id,
            group_id,
            index,
            pipeline_idx,
        )
        .await?;
    }
}

/// Leave a segment whose last write failed and continue in a new one. The
/// segment is sealed at `acknowledged_len`, what it held before that write:
/// nothing of the failed batch is read from it again.
#[allow(clippy::too_many_arguments)]
async fn abandon_segment(
    segment: &mut WalSegment,
    acknowledged_len: u64,
    meta: &mut SegmentMetaWriter,
    backend: &Arc<IoBackend>,
    pipeline_path: &std::path::Path,
    next_segment_id: &Arc<AtomicU64>,
    group_id: PxGroupId,
    index: &Arc<ShardedSegmentIndex>,
    pipeline_idx: usize,
) -> io::Result<()> {
    segment.abandon(acknowledged_len);
    meta.seal(&[segment.sealed_entry()]).await?;
    register_sealed(index, segment, pipeline_idx);
    *segment = create_segment(backend, pipeline_path, next_segment_id, group_id).await?;
    Ok(())
}

/// Publish what the active segment holds. After a rotation the records
/// just written are in the sealed segment, and this names the new one.
fn publish_active_tail(active_tail: &ArcSwapOption<ActiveTail>, segment: &WalSegment, pipeline_idx: usize) {
    active_tail.store(Some(Arc::new(ActiveTail {
        disk_idx: pipeline_idx,
        segment_id: segment.segment_id,
        epoch: segment.epoch(),
        written_len: segment.len(),
        min_slot: if segment.max_slot == 0 {
            0
        } else {
            segment.min_slot
        },
        max_slot: segment.max_slot,
    })));
}

/// Send each pending write its resolved `SlotLocation`.
fn resolve_batch_acks(batch: &mut Vec<PendingWrite>, offsets: &[u64], pipeline_idx: usize, segment_id: u64) {
    for (i, req) in batch.drain(..).enumerate() {
        let _ = req.ack.send(Ok(SlotLocation {
            disk_idx: pipeline_idx,
            segment_id,
            file_offset: offsets[i],
        }));
    }
}

/// Process pending seal acks collected during the wake-drain phase.
/// Each seal ack triggers a segment seal + new-segment open cycle.
/// Returns `false` if a fatal error occurred and the writer loop should exit.
#[allow(clippy::too_many_arguments)]
async fn process_pending_seal_acks(
    segment: &mut WalSegment,
    meta: &mut SegmentMetaWriter,
    pending_seal_acks: &mut Vec<oneshot::Sender<io::Result<()>>>,
    rx: &mut mpsc::UnboundedReceiver<WriterCommand>,
    backend: &Arc<IoBackend>,
    pipeline_path: &std::path::Path,
    next_segment_id: &Arc<AtomicU64>,
    group_id: PxGroupId,
    index: &Arc<ShardedSegmentIndex>,
    pipeline_idx: usize,
    failed: &Arc<AtomicBool>,
) -> bool {
    for ack in pending_seal_acks.drain(..) {
        if !handle_seal_command(
            segment,
            meta,
            ack,
            rx,
            backend,
            pipeline_path,
            next_segment_id,
            group_id,
            index,
            pipeline_idx,
            failed,
        )
        .await
        {
            return false;
        }
    }
    true
}

/// Maximum number of `IoSlice` entries per `writev` call. Linux `IOV_MAX` is
/// 1024; macOS is the same. We use a conservative constant to avoid platform
/// probes at runtime.
const MAX_IOV: usize = 1024;

/// Write a batch of encoded records to the segment in vectored writes,
/// then `fdatasync`. Fills `offsets` with the file offset of each record in
/// the batch. The caller-owned `offsets` Vec is cleared and reused across
/// batches to avoid per-batch heap allocation.
async fn write_batch(
    segment: &mut WalSegment,
    batch: &mut [PendingWrite],
    offsets: &mut Vec<u64>,
    skip_fsync: bool,
    fsync_summary: &OnceLock<Arc<LatencySummary>>,
    write_bandwidth: &OnceLock<Arc<Bandwidth>>,
) -> io::Result<()> {
    if batch.is_empty() {
        return Ok(());
    }

    // Compute per-record offsets from the current segment tail.
    offsets.clear();
    offsets.reserve(batch.len());
    let base_offset = segment.len();
    let mut cur = base_offset;
    let mut slice_count = 0;
    // One clock read for the batch: this replica's time of the write.
    let write_time = write_time_debug_ms();
    for req in batch.iter_mut() {
        // The frame id names this segment; a continuation names its record's offset.
        req.encoded.place(segment.epoch(), cur, write_time);
        offsets.push(cur);
        cur += req.encoded.total_len() as u64;
        slice_count += req.encoded.io_slice_count();
    }
    let batch = &*batch;
    let total_len = cur - base_offset;
    segment.reserve_batch(cur)?;

    // Retain whole records in each submission. This also bounds the
    // descriptor allocation when a batch needs multiple writes.
    let split = slice_count > MAX_IOV;
    let mut io_slices = Vec::with_capacity(slice_count.min(MAX_IOV));
    for req in batch {
        if split && io_slices.len() + req.encoded.io_slice_count() > MAX_IOV {
            segment.write_raw_vectored(&io_slices).await?;
            io_slices.clear();
        }
        req.encoded.append_io_slices(&mut io_slices);
    }
    segment.write_raw_vectored(&io_slices).await?;

    // Single durable flush for the whole batch — skipped when skip_fsync is
    // set (benchmark isolation mode: data written but not durably flushed).
    if !skip_fsync {
        let fsync_start = Instant::now();
        segment.fdatasync().await?;
        if let Some(s) = fsync_summary.get() {
            #[allow(clippy::cast_possible_truncation)]
            s.observe(fsync_start.elapsed().as_nanos() as u64);
        }
    }

    // Update segment metadata (min/max slot, record_count) once the batch is
    // durable: a segment left after a failed write counts none of it.
    for req in batch {
        if req.slot != 0 {
            if req.slot < segment.min_slot {
                segment.min_slot = req.slot;
            }
            if req.slot > segment.max_slot {
                segment.max_slot = req.slot;
            }
        }
        segment.record_count += 1;
        segment.max_term = segment.max_term.max(req.term);
        if let Some(voted_for) = req.vote {
            segment.note_vote(req.term, voted_for);
        }
    }

    // Observe batch write bytes (regardless of fsync — the write happened).
    if let Some(bw) = write_bandwidth.get() {
        #[allow(clippy::cast_possible_truncation)]
        bw.observe(total_len);
    }

    trace!(
        segment_id = segment.segment_id,
        records = batch.len(),
        bytes = total_len,
        "batch written and flushed"
    );

    Ok(())
}

/// Create a new segment, allocating the next segment id.
async fn create_segment(
    backend: &IoBackend,
    path: &std::path::Path,
    next_segment_id: &AtomicU64,
    group_id: PxGroupId,
) -> io::Result<WalSegment> {
    let seg_id = next_segment_id.fetch_add(1, Ordering::Relaxed);
    WalSegment::create(backend, path, seg_id, group_id).await
}

/// Register a sealed segment in the index.
fn register_sealed(index: &ShardedSegmentIndex, segment: &WalSegment, pipeline_idx: usize) {
    let meta = SegmentMeta {
        segment_id: segment.segment_id,
        disk_idx: pipeline_idx,
        min_slot: segment.min_slot,
        max_slot: segment.max_slot,
        record_count: segment.record_count,
        max_term: segment.max_term,
        vote_term: segment.vote_term,
    };
    index.register_segment(pipeline_idx, meta);
    debug!(
        segment_id = segment.segment_id,
        min_slot = segment.min_slot,
        max_slot = segment.max_slot,
        "segment sealed"
    );
}

/// Fail all pending writes in a batch with the given error. Drains the
/// batch Vec in place so the allocation can be reused across wake cycles.
fn fail_batch(batch: &mut Vec<PendingWrite>, e: &io::Error) {
    let kind = e.kind();
    for req in batch.drain(..) {
        let _ = req
            .ack
            .send(Err(io::Error::new(kind, "WAL durable flush failed")));
    }
}

/// Reject new commands and fail every command already accepted by the channel.
async fn drain_and_fail_all(rx: &mut mpsc::UnboundedReceiver<WriterCommand>) {
    rx.close();
    while let Some(cmd) = rx.recv().await {
        match cmd {
            WriterCommand::Write(req) => {
                let _ = req.ack.send(Err(io::Error::other("WAL disk failed")));
            }
            WriterCommand::Seal { ack }
            | WriterCommand::Flush { ack }
            | WriterCommand::Remove { ack, .. } => {
                let _ = ack.send(Err(io::Error::other("WAL disk failed")));
            }
            WriterCommand::Unlinked { .. } => {}
        }
    }
}
