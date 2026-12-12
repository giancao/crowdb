use crowdb_diskio_client::DiskWriteView;
mod repair;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use crowdb_protocol::chunkdb::rpc::{Chunk, Strip};
use crowdb_protocol::common::ChunkId;
use crowdb_protocol::diskdb::rpc::Segment;
use tokio::task::{JoinHandle, JoinSet};

use crate::metrics::SmallWriteMetrics;
use crate::negative_list::FailedDiskList;
use crate::{ChunkAllocator, DiskWriter, IoError, Result};

pub struct MirrorStripFlow {
    allocator: Arc<dyn ChunkAllocator>,
    disk_writer: Arc<dyn DiskWriter>,
    failed_disks: Arc<FailedDiskList>,
    attempts: usize,
    writer_epoch: u64,
    sync: bool,
    writer_deadline: Option<tokio::time::Instant>,
    resolve_ambiguity: bool,
    metrics: Option<Arc<SmallWriteMetrics>>,
}

impl MirrorStripFlow {
    pub fn new(
        allocator: Arc<dyn ChunkAllocator>,
        disk_writer: Arc<dyn DiskWriter>,
        writer_epoch: u64,
        attempts: usize,
        sync: bool,
    ) -> Result<Self> {
        Self::with_shared_failures(
            allocator,
            disk_writer,
            Arc::new(FailedDiskList::new(Duration::from_secs(60))),
            writer_epoch,
            attempts,
            sync,
        )
    }

    pub fn with_shared_failures(
        allocator: Arc<dyn ChunkAllocator>,
        disk_writer: Arc<dyn DiskWriter>,
        failed_disks: Arc<FailedDiskList>,
        writer_epoch: u64,
        attempts: usize,
        sync: bool,
    ) -> Result<Self> {
        if writer_epoch == 0 || attempts == 0 {
            return Err(IoError::Internal("invalid mirror-strip writer policy".into()));
        }
        Ok(Self {
            allocator,
            disk_writer,
            failed_disks,
            attempts,
            writer_epoch,
            sync,
            writer_deadline: None,
            resolve_ambiguity: false,
            metrics: None,
        })
    }

    #[must_use]
    pub fn resolve_ambiguity(mut self) -> Self {
        self.resolve_ambiguity = true;
        self
    }

    pub(crate) fn set_writer_deadline(&mut self, deadline: tokio::time::Instant) {
        self.writer_deadline = Some(deadline);
    }

    pub(crate) fn with_small_write_metrics(
        mut self,
        failed_disks: Arc<FailedDiskList>,
        metrics: Arc<SmallWriteMetrics>,
    ) -> Self {
        self.failed_disks = failed_disks;
        self.metrics = Some(metrics);
        self
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn write(
        &self,
        chunk: &mut Chunk,
        strip_sequence: u16,
        block_offset: u64,
        data: Bytes,
        full_image: Bytes,
        pending_advance: &mut Option<JoinHandle<Result<Chunk>>>,
    ) -> Result<()> {
        self.write_views(
            chunk,
            strip_sequence,
            block_offset,
            vec![data],
            &[full_image],
            pending_advance,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn write_views(
        &self,
        chunk: &mut Chunk,
        strip_sequence: u16,
        block_offset: u64,
        data: Vec<Bytes>,
        full_image: &[Bytes],
        pending_advance: &mut Option<JoinHandle<Result<Chunk>>>,
    ) -> Result<()> {
        let full: Vec<_> = full_image.iter().cloned().map(DiskWriteView::Data).collect();
        self.write_extents(
            chunk,
            strip_sequence,
            block_offset,
            data.into_iter().map(DiskWriteView::Data).collect(),
            &full,
            pending_advance,
        )
        .await
    }

    pub(crate) async fn write_extents(
        &self,
        chunk: &mut Chunk,
        strip_sequence: u16,
        block_offset: u64,
        data: Vec<DiskWriteView>,
        full_image: &[DiskWriteView],
        pending_advance: &mut Option<JoinHandle<Result<Chunk>>>,
    ) -> Result<()> {
        let data_len: usize = data.iter().map(DiskWriteView::len).sum();
        let expected_image_len = usize::try_from(block_offset)
            .ok()
            .and_then(|offset| offset.checked_add(data_len))
            .ok_or_else(|| IoError::WriteFailed("mirror image length overflows".into()))?;
        if data.is_empty() || data.iter().any(DiskWriteView::is_empty) {
            return Err(IoError::Internal("mirror image has invalid view geometry".into()));
        }
        let strip = chunk
            .strips
            .iter()
            .find(|strip| strip.strip_sequence == strip_sequence)
            .ok_or_else(|| IoError::MetadataConflict("mirror strip disappeared".into()))?;
        let Some(Strip::MirrorStrip(mirror)) = &strip.strip else {
            return Err(IoError::MetadataConflict("strip is not mirrored".into()));
        };
        let unit_bytes = u64::from(strip.unit_kb) * 1024;
        if mirror.segments.is_empty()
            || unit_bytes == 0
            || expected_image_len
                > usize::try_from(strip.capacity)
                    .unwrap_or(usize::MAX)
                    .saturating_mul(1024)
        {
            return Err(IoError::MetadataConflict(
                "mirror strip has invalid write geometry".into(),
            ));
        }
        let failed = self
            .write_segments(
                chunk.id,
                strip_sequence,
                &mirror.segments,
                unit_bytes,
                block_offset,
                data,
            )
            .await?;
        if !failed.is_empty() {
            if let Some(pending) = pending_advance.take() {
                *chunk = pending.await.map_err(|error| {
                    IoError::WriteFailed(format!("background advance task panicked: {error}"))
                })??;
            }
        }
        if !failed.is_empty()
            && full_image.iter().map(DiskWriteView::len).sum::<usize>() != expected_image_len
        {
            return Err(IoError::Internal(
                "mirror repair prefix has invalid geometry".into(),
            ));
        }
        for segment in failed {
            self.repair(chunk, strip_sequence, segment, full_image, unit_bytes)
                .await?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn write_segments(
        &self,
        chunk_id: Option<ChunkId>,
        strip_sequence: u16,
        segments: &[Segment],
        unit_bytes: u64,
        block_offset: u64,
        data: Vec<DiskWriteView>,
    ) -> Result<Vec<Segment>> {
        if self
            .writer_deadline
            .is_some_and(|deadline| tokio::time::Instant::now() >= deadline)
        {
            return Err(IoError::WriterLeaseExpired);
        }
        let mut writes = JoinSet::new();
        for segment in segments {
            let segment = *segment;
            let disk_writer = Arc::clone(&self.disk_writer);
            let data = data.clone();
            let sync = self.sync;
            let deadline = self.writer_deadline;
            writes.spawn(async move {
                let result = if sync || deadline.is_some() {
                    disk_writer
                        .write_synchronized_extents(
                            &segment,
                            unit_bytes,
                            block_offset,
                            data,
                            deadline.map(tokio::time::Instant::into_std),
                        )
                        .await
                } else {
                    disk_writer
                        .write_views_at_byte_offset(
                            &segment,
                            unit_bytes,
                            block_offset,
                            data.into_iter().map(DiskWriteView::into_bytes).collect(),
                        )
                        .await
                };
                (segment, result)
            });
        }
        let mut failed = Vec::new();
        while let Some(result) = writes.join_next().await {
            let (segment, result) = result
                .map_err(|error| IoError::WriteFailed(format!("mirror writer task failed: {error}")))?;
            if let Err(error) = result {
                tracing::warn!(?chunk_id, strip_sequence, ?segment, %error, "mirror strip disk write failed");
                failed.push(segment);
            }
        }
        if !failed.is_empty()
            && self
                .writer_deadline
                .is_some_and(|at| tokio::time::Instant::now() >= at)
        {
            return Err(IoError::WriterLeaseExpired);
        }
        Ok(failed)
    }
}
