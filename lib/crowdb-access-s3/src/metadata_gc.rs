// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Bounded S3 Chunk-KV metadata garbage collection for obsolete completed
//! cleanup records, aborted multipart sessions, replaced unselected multipart
//! generations, and empty bucket tombstones.

mod multipart;

use std::sync::Arc;
use std::time::Duration;

use crowdb_chunk_kv_client::{ClientError, MultiScanOutcome};
use crowdb_protocol::chunk_kv::RpcValue;

use crate::bucket::BucketError;
use crate::cleanup::RangeReclaimer;
use crate::metadata::{
    BucketId, BucketNameRecord, ChunkKvMetadataStore, CleanupRecord, CleanupState, MetadataKey,
    MetadataRecordError, MetadataStoreError, MultipartPartRecord, MultipartSessionRecord, ObjectRecord,
    TenantId,
};
use crate::metrics::S3Metrics;

/// Default retention before pruning `Completed` cleanup records (24 hours).
pub const DEFAULT_COMPLETED_CLEANUP_RETENTION_MS: u64 = 24 * 60 * 60 * 1_000;
/// Default retention before pruning `Aborted` multipart uploads and replaced
/// unselected generations (24 hours).
pub const DEFAULT_ABORTED_MULTIPART_RETENTION_MS: u64 = 24 * 60 * 60 * 1_000;
/// Default maximum items inspected per metadata GC step.
pub const DEFAULT_METADATA_GC_MAX_ITEMS: usize = 32;
/// Default foreground in-flight ceiling above which metadata GC yields.
pub const DEFAULT_METADATA_GC_MAX_FOREGROUND_IN_FLIGHT: u64 = 64;
const DEFAULT_STEP_TIMEOUT_MS: u64 = 2_000;
pub(super) const MAX_GC_SCAN_BYTES: usize = 5 * 1024 * 1024;

/// Bounded policy knobs for [`S3MetadataGcSweep`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct S3MetadataGcConfig {
    pub completed_cleanup_retention_ms: u64,
    pub aborted_multipart_retention_ms: u64,
    pub max_items_per_step: usize,
    pub max_foreground_in_flight: u64,
    pub step_timeout_ms: u64,
}

impl Default for S3MetadataGcConfig {
    fn default() -> Self {
        Self {
            completed_cleanup_retention_ms: DEFAULT_COMPLETED_CLEANUP_RETENTION_MS,
            aborted_multipart_retention_ms: DEFAULT_ABORTED_MULTIPART_RETENTION_MS,
            max_items_per_step: DEFAULT_METADATA_GC_MAX_ITEMS,
            max_foreground_in_flight: DEFAULT_METADATA_GC_MAX_FOREGROUND_IN_FLIGHT,
            step_timeout_ms: DEFAULT_STEP_TIMEOUT_MS,
        }
    }
}

/// Summary of one bounded [`S3MetadataGcSweep::step`] invocation.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MetadataGcStep {
    pub reclaimable: usize,
    pub freed: usize,
    pub pinned: usize,
    pub quarantined: usize,
    pub throttled: bool,
    pub more: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum MetadataGcError {
    #[error(transparent)]
    Bucket(#[from] BucketError),
    #[error(transparent)]
    Store(#[from] MetadataStoreError),
    #[error("S3 metadata GC step exceeded its local work budget")]
    WorkLimit,
    #[error("oversized bucket discovery row retained for later rounds")]
    OversizedBucketRow,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BucketStage {
    CleanupRecords,
    MultipartUploads,
}

struct BucketCursor {
    id: BucketId,
    stage: BucketStage,
    after: Option<Vec<u8>>,
}

/// Restart-safe, bounded S3 Chunk-KV metadata garbage collector.
pub struct S3MetadataGcSweep {
    pub(super) store: Arc<ChunkKvMetadataStore>,
    pub(super) tenant: TenantId,
    pub(super) reclaimer: Arc<dyn RangeReclaimer>,
    pub(super) config: S3MetadataGcConfig,
    pub(super) metrics: Option<Arc<S3Metrics>>,
    tombstone_next: Option<Vec<u8>>,
    tombstones_done: bool,
    bucket_start: Option<Vec<u8>>,
    current: Option<BucketCursor>,
    scanning: bool,
}

impl S3MetadataGcSweep {
    #[must_use]
    pub fn new(
        store: Arc<ChunkKvMetadataStore>,
        tenant: TenantId,
        reclaimer: Arc<dyn RangeReclaimer>,
        config: S3MetadataGcConfig,
    ) -> Self {
        Self {
            store,
            tenant,
            reclaimer,
            config,
            metrics: None,
            tombstone_next: None,
            tombstones_done: false,
            bucket_start: None,
            current: None,
            scanning: false,
        }
    }

    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<S3Metrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Runs one bounded metadata-GC window, yielding immediately under
    /// foreground S3 request pressure.
    ///
    /// # Errors
    /// Retains forward cursor progress across corrupt rows or transient errors.
    pub async fn step(&mut self, now_ms: u64) -> Result<MetadataGcStep, MetadataGcError> {
        if let Some(metrics) = &self.metrics {
            if metrics.in_flight() > self.config.max_foreground_in_flight {
                return Ok(MetadataGcStep {
                    throttled: true,
                    more: true,
                    ..MetadataGcStep::default()
                });
            }
        }
        if self.scanning {
            self.current = None;
            self.scanning = false;
        }
        let timeout = Duration::from_millis(self.config.step_timeout_ms.max(1));
        if let Ok(result) = tokio::time::timeout(timeout, self.advance(now_ms)).await {
            result
        } else {
            if self.scanning {
                self.current = None;
                self.scanning = false;
            }
            Err(MetadataGcError::WorkLimit)
        }
    }

    async fn advance(&mut self, now_ms: u64) -> Result<MetadataGcStep, MetadataGcError> {
        if !self.tombstones_done {
            return self.advance_bucket_tombstones().await;
        }
        if self.current.is_some() {
            return self.advance_bucket_stage(now_ms).await;
        }
        let start = self
            .bucket_start
            .clone()
            .unwrap_or_else(|| MetadataKey::tenant_prefix(&self.tenant));
        let end = MetadataKey::tenant_end(&self.tenant);
        if start >= end {
            return Ok(self.finish_round());
        }
        let page = self
            .store
            .scan_one_observed(start, end, MAX_GC_SCAN_BYTES)
            .await
            .map_err(BucketError::from)?;
        let page = match page {
            MultiScanOutcome::Page(page) => page,
            MultiScanOutcome::OversizedRow { key } => {
                self.observe_hint(&key)?;
                return Err(MetadataGcError::OversizedBucketRow);
            }
        };
        let Some(item) = page.items.into_iter().next() else {
            return Ok(self.finish_round());
        };
        self.observe_hint(&item.key)?;
        Ok(MetadataGcStep {
            more: true,
            ..MetadataGcStep::default()
        })
    }

    fn finish_round(&mut self) -> MetadataGcStep {
        self.tombstone_next = None;
        self.tombstones_done = false;
        self.bucket_start = None;
        self.current = None;
        MetadataGcStep {
            more: false,
            ..MetadataGcStep::default()
        }
    }

    fn observe_hint(&mut self, key: &[u8]) -> Result<(), MetadataGcError> {
        let prefix = MetadataKey::tenant_prefix(&self.tenant);
        let suffix = key
            .strip_prefix(prefix.as_slice())
            .ok_or(BucketError::Record(MetadataRecordError::Invalid))?;
        let Some(bytes) = suffix.get(..16) else {
            self.bucket_start = Some(after_key(Some(key), Vec::new));
            return Ok(());
        };
        let mut id = [0u8; 16];
        id.copy_from_slice(bytes);
        let id = BucketId::new(id);
        self.bucket_start = Some(MetadataKey::bucket_end(&self.tenant, id));
        self.current = Some(BucketCursor {
            id,
            stage: BucketStage::CleanupRecords,
            after: None,
        });
        Ok(())
    }

    async fn advance_bucket_tombstones(&mut self) -> Result<MetadataGcStep, MetadataGcError> {
        let start = self
            .tombstone_next
            .clone()
            .unwrap_or_else(|| MetadataKey::bucket_name_prefix(&self.tenant));
        let end = MetadataKey::bucket_name_end(&self.tenant);
        if start >= end {
            self.tombstones_done = true;
            self.tombstone_next = None;
            return Ok(MetadataGcStep {
                more: true,
                ..MetadataGcStep::default()
            });
        }
        let page = match self
            .store
            .scan_page(
                start.clone(),
                end.clone(),
                self.config.max_items_per_step.max(1),
                MAX_GC_SCAN_BYTES,
                None,
            )
            .await
        {
            Ok(page) => page,
            Err(MetadataStoreError::Client(ClientError::TooLarge)) => {
                self.skip_oversized_tombstone_row(start, end).await?;
                return Ok(MetadataGcStep {
                    more: true,
                    ..MetadataGcStep::default()
                });
            }
            Err(error) => return Err(error.into()),
        };

        let mut step = MetadataGcStep {
            more: true,
            ..MetadataGcStep::default()
        };
        for item in &page.items {
            if let Some(jump) = self.foreign_bucket_resource_jump(&item.key, &item.value) {
                self.tombstone_next = Some(jump);
                return Ok(step);
            }
            self.tombstone_next = Some(after_key(Some(&item.key), Vec::new));
            self.process_bucket_name_row(item, &mut step).await?;
        }
        if page.continuation.is_none() {
            self.tombstones_done = true;
            self.tombstone_next = None;
        }
        Ok(step)
    }

    async fn skip_oversized_tombstone_row(
        &mut self,
        start: Vec<u8>,
        end: Vec<u8>,
    ) -> Result<(), MetadataGcError> {
        match self
            .store
            .scan_one_observed(start, end, MAX_GC_SCAN_BYTES)
            .await?
        {
            MultiScanOutcome::OversizedRow { key } => {
                self.tombstone_next = Some(after_key(Some(&key), Vec::new));
            }
            MultiScanOutcome::Page(page) => {
                if let Some(last) = page.items.last() {
                    self.tombstone_next = Some(after_key(Some(&last.key), Vec::new));
                } else {
                    self.tombstones_done = true;
                    self.tombstone_next = None;
                }
            }
        }
        Ok(())
    }

    async fn process_bucket_name_row(
        &self,
        item: &RpcValue,
        step: &mut MetadataGcStep,
    ) -> Result<(), MetadataGcError> {
        let Ok(record) = BucketNameRecord::decode(&item.value) else {
            return Ok(());
        };
        if record.tenant != self.tenant
            || MetadataKey::bucket_name(&self.tenant, &record.name)
                .map_or(true, |expected| expected != item.key)
        {
            return Ok(());
        }
        if !record.tombstone || self.bucket_has_any_residual_key(record.bucket_id).await? {
            self.record_pinned(step, 1);
            return Ok(());
        }
        self.record_reclaimable(step, 1);
        let (applied, _) = self
            .store
            .conditional_delete_revision(item.key.clone(), item.revision)
            .await?;
        if applied {
            self.record_freed(step, 1);
        }
        Ok(())
    }

    fn foreign_bucket_resource_jump(&self, key: &[u8], value: &[u8]) -> Option<Vec<u8>> {
        let bucket_id = if let Ok(rec) = ObjectRecord::decode(value) {
            (MetadataKey::object(&self.tenant, rec.bucket_id, &rec.key)
                .ok()
                .as_deref()
                == Some(key))
            .then_some(rec.bucket_id)
        } else if let Ok(rec) = MultipartSessionRecord::decode_unbound(value) {
            (MetadataKey::multipart_session(&self.tenant, rec.bucket_id, &rec.upload_id) == key)
                .then_some(rec.bucket_id)
        } else if let Ok(rec) = MultipartPartRecord::decode_unbound(value) {
            let matches_part =
                MetadataKey::multipart_part(&self.tenant, rec.bucket_id, &rec.upload_id, rec.number)
                    .ok()
                    .as_deref()
                    == Some(key);
            let matches_gen = MetadataKey::multipart_part_generation(
                &self.tenant,
                rec.bucket_id,
                &rec.upload_id,
                rec.number,
                rec.revision,
            )
            .ok()
            .as_deref()
                == Some(key);
            (matches_part || matches_gen).then_some(rec.bucket_id)
        } else if let Ok(rec) = CleanupRecord::decode_for_key(&self.tenant, key, value) {
            Some(rec.bucket_id)
        } else if MetadataKey::matches_multipart_index(&self.tenant, key, value) {
            let suffix = key.strip_prefix(MetadataKey::tenant_prefix(&self.tenant).as_slice())?;
            let bytes: [u8; 16] = suffix.get(..16)?.try_into().ok()?;
            Some(BucketId::new(bytes))
        } else {
            None
        }?;
        let jump = MetadataKey::cleanup_end(&self.tenant, bucket_id);
        (jump.as_slice() > key).then_some(jump)
    }

    async fn bucket_has_any_residual_key(&self, bucket_id: BucketId) -> Result<bool, MetadataStoreError> {
        match self
            .store
            .scan_one_observed(
                MetadataKey::bucket_prefix(&self.tenant, bucket_id),
                MetadataKey::bucket_end(&self.tenant, bucket_id),
                MAX_GC_SCAN_BYTES,
            )
            .await?
        {
            MultiScanOutcome::OversizedRow { .. } => Ok(true),
            MultiScanOutcome::Page(page) => Ok(!page.items.is_empty()),
        }
    }

    async fn advance_bucket_stage(&mut self, now_ms: u64) -> Result<MetadataGcStep, MetadataGcError> {
        let stage = self.current.as_ref().expect("bucket selected").stage;
        match stage {
            BucketStage::CleanupRecords => self.advance_cleanup_records(now_ms).await,
            BucketStage::MultipartUploads => self.advance_multipart_uploads(now_ms).await,
        }
    }

    async fn advance_cleanup_records(&mut self, now_ms: u64) -> Result<MetadataGcStep, MetadataGcError> {
        let bucket = self.current.as_ref().expect("bucket selected").id;
        let start = after_key(
            self.current.as_ref().expect("bucket selected").after.as_deref(),
            || MetadataKey::cleanup_prefix(&self.tenant, bucket),
        );
        self.scanning = true;
        let result = self
            .store
            .scan_page(
                start,
                MetadataKey::cleanup_end(&self.tenant, bucket),
                self.config.max_items_per_step.max(1),
                MAX_GC_SCAN_BYTES,
                None,
            )
            .await;
        self.scanning = false;
        let page = match result {
            Ok(page) => page,
            Err(error) => {
                self.current = None;
                return Err(error.into());
            }
        };
        let mut step = MetadataGcStep {
            more: true,
            ..MetadataGcStep::default()
        };
        for item in page.items {
            self.current.as_mut().expect("bucket selected").after = Some(item.key.clone());
            let Ok(record) = CleanupRecord::decode_for_key(&self.tenant, &item.key, &item.value) else {
                self.record_quarantined(&mut step, 1);
                continue;
            };
            match record.state {
                CleanupState::Pending => self.record_pinned(&mut step, 1),
                CleanupState::Quarantined { .. } => self.record_quarantined(&mut step, 1),
                CleanupState::Completed { completed_at_ms } => {
                    let due = completed_at_ms.saturating_add(self.config.completed_cleanup_retention_ms);
                    if now_ms < due {
                        self.record_pinned(&mut step, 1);
                        continue;
                    }
                    self.record_reclaimable(&mut step, 1);
                    let (applied, _) = self
                        .store
                        .conditional_delete_revision(item.key, item.revision)
                        .await?;
                    if applied {
                        self.record_freed(&mut step, 1);
                    }
                }
            }
        }
        if page.continuation.is_none() {
            let current = self.current.as_mut().expect("bucket selected");
            current.stage = BucketStage::MultipartUploads;
            current.after = None;
        }
        Ok(step)
    }

    async fn advance_multipart_uploads(&mut self, now_ms: u64) -> Result<MetadataGcStep, MetadataGcError> {
        let bucket = self.current.as_ref().expect("bucket selected").id;
        let start = after_key(
            self.current.as_ref().expect("bucket selected").after.as_deref(),
            || MetadataKey::multipart_session_prefix(&self.tenant, bucket),
        );
        self.scanning = true;
        let result = self
            .store
            .scan_page(
                start,
                MetadataKey::multipart_session_end(&self.tenant, bucket),
                self.config.max_items_per_step.max(1),
                MAX_GC_SCAN_BYTES,
                None,
            )
            .await;
        self.scanning = false;
        let page = match result {
            Ok(page) => page,
            Err(error) => {
                self.current = None;
                return Err(error.into());
            }
        };
        let mut step = MetadataGcStep {
            more: true,
            ..MetadataGcStep::default()
        };
        let started = tokio::time::Instant::now();
        let soft_budget = Duration::from_millis((self.config.step_timeout_ms.max(1) / 2).max(1));
        let mut completed_page = true;
        for (idx, index) in page.items.into_iter().enumerate() {
            if idx > 0 && started.elapsed() >= soft_budget {
                completed_page = false;
                break;
            }
            self.current.as_mut().expect("bucket selected").after = Some(index.key.clone());
            self.process_multipart_index(bucket, index, now_ms, &mut step)
                .await?;
        }
        if completed_page && page.continuation.is_none() {
            self.current = None;
        }
        Ok(step)
    }

    pub(super) fn record_reclaimable(&self, step: &mut MetadataGcStep, count: usize) {
        step.reclaimable += count;
        if let Some(metrics) = &self.metrics {
            metrics.record_metadata_gc_reclaimable(count);
        }
    }

    pub(super) fn record_freed(&self, step: &mut MetadataGcStep, count: usize) {
        step.freed += count;
        if let Some(metrics) = &self.metrics {
            metrics.record_metadata_gc_freed(count);
        }
    }

    pub(super) fn record_pinned(&self, step: &mut MetadataGcStep, count: usize) {
        step.pinned += count;
        if let Some(metrics) = &self.metrics {
            metrics.record_metadata_gc_pinned(count);
        }
    }

    pub(super) fn record_quarantined(&self, step: &mut MetadataGcStep, count: usize) {
        step.quarantined += count;
        if let Some(metrics) = &self.metrics {
            metrics.record_metadata_gc_quarantined(count);
        }
    }
}

pub(super) fn after_key(after: Option<&[u8]>, start: impl FnOnce() -> Vec<u8>) -> Vec<u8> {
    after.map_or_else(start, |after| {
        let mut next = after.to_vec();
        next.push(0);
        next
    })
}
