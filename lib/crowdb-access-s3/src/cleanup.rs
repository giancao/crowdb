// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Durable deleted-object cleanup admission and bounded background reclamation
//! via `ChunkDB`'s idempotent `DeleteChunkRange` / `DeleteChunk` interfaces.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crowdb_chunk_client::{ChunkAllocator, IoError, ReclaimOutcome};
use crowdb_chunk_kv_client::MultiScanOutcome;
use crowdb_protocol::chunkdb::rpc::{ChunkType, Location};
use crowdb_protocol::common::ChunkId;

use crate::bucket::BucketError;
use crate::execution::{object_error, DeleteObjectFailure};
use crate::integrity::is_multipart_checksum;
use crate::metadata::{
    locations_overlap, normalize_quarantine_reason, BucketId, ChunkKvMetadataStore, CleanupRecord,
    CleanupState, MetadataKey, MetadataRecordError, MetadataStoreError, ObjectRecord, PutIfAbsentOutcome,
    TenantId,
};
use crate::metrics::S3Metrics;
use crate::object::{self, ObjectMetadataError, SelectedObject};
use crate::retrieval;

/// Default reader-validity grace before reclaiming a deleted S3 generation.
pub const DEFAULT_CLEANUP_GRACE_MS: u64 = 30_000;
/// Default number of cleanup records inspected per sweep step.
pub const DEFAULT_CLEANUP_MAX_ITEMS_PER_STEP: usize = 32;
/// Default retry cap before quarantining an unprogressable cleanup record.
pub const DEFAULT_CLEANUP_MAX_ATTEMPTS: u32 = 32;
const DEFAULT_STEP_TIMEOUT_MS: u64 = 2_000;
const MAX_CLEANUP_SCAN_BYTES: usize = 5 * 1024 * 1024;
const MAX_DELETE_CAS_ATTEMPTS: usize = 4;
const MAX_RECORD_REFRESH_ATTEMPTS: usize = 4;

/// Bounded policy knobs for [`S3CleanupSweep`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct S3CleanupConfig {
    pub max_items_per_step: usize,
    pub max_attempts: u32,
    pub step_timeout_ms: u64,
}

impl Default for S3CleanupConfig {
    fn default() -> Self {
        Self {
            max_items_per_step: DEFAULT_CLEANUP_MAX_ITEMS_PER_STEP,
            max_attempts: DEFAULT_CLEANUP_MAX_ATTEMPTS,
            step_timeout_ms: DEFAULT_STEP_TIMEOUT_MS,
        }
    }
}

/// Classification of physical reclamation errors.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ReclaimError {
    #[error("permanent reclamation rejection: {0}")]
    Permanent(String),
    #[error("transient reclamation failure: {0}")]
    Transient(String),
}

/// Physical range/chunk reclamation boundary used by [`S3CleanupSweep`].
pub trait RangeReclaimer: Send + Sync {
    fn reclaim<'a>(
        &'a self,
        location: &'a Location,
    ) -> Pin<Box<dyn Future<Output = Result<ReclaimOutcome, ReclaimError>> + Send + 'a>>;
}

/// Production reclaimer delegating to `crowdb_chunk_client::reclaim_location`
/// (`DeleteChunkRange` for `S3Shared`, `DeleteChunk` for `S3Dedicated`).
pub struct ChunkClientReclaimer {
    allocator: Arc<dyn ChunkAllocator>,
}

impl ChunkClientReclaimer {
    #[must_use]
    pub fn new(allocator: Arc<dyn ChunkAllocator>) -> Self {
        Self { allocator }
    }
}

impl RangeReclaimer for ChunkClientReclaimer {
    fn reclaim<'a>(
        &'a self,
        location: &'a Location,
    ) -> Pin<Box<dyn Future<Output = Result<ReclaimOutcome, ReclaimError>> + Send + 'a>> {
        Box::pin(async move {
            match crowdb_chunk_client::reclaim_location(self.allocator.as_ref(), location).await {
                Ok(outcome) => Ok(outcome),
                Err(IoError::MetadataConflict(msg) | IoError::InvalidArgument(msg)) => {
                    Err(ReclaimError::Permanent(msg))
                }
                Err(error) => Err(ReclaimError::Transient(error.to_string())),
            }
        })
    }
}

/// Foreground logical deletion that persists (or refreshes) a deterministic
/// `CleanupRecord` before atomically removing the exact observed object
/// revision. Pre-delete errors never report [`DeleteObjectFailure::Uncertain`].
///
/// # Errors
/// Returns definite pre-delete failures or an uncertain object-delete mutation
/// after a lost transport reply; never waits for physical `ChunkDB` reclamation.
pub async fn delete_object_with_cleanup(
    store: &ChunkKvMetadataStore,
    tenant: &TenantId,
    bucket_id: BucketId,
    key: &[u8],
    grace_ms: u64,
    metrics: Option<&S3Metrics>,
) -> Result<(), DeleteObjectFailure> {
    let object_key = MetadataKey::object(tenant, bucket_id, key)
        .map_err(|err| DeleteObjectFailure::Error(object_error(&ObjectMetadataError::from(err))))?;
    let mut selected = object::head_versioned(store, tenant, bucket_id, key)
        .await
        .map_err(|err| DeleteObjectFailure::Error(object_error(&err)))?;

    for _ in 0..MAX_DELETE_CAS_ATTEMPTS {
        let Some(current) = selected.take() else {
            // Confirm absence atomically without deleting any concurrent PUT:
            // Revision(0) never matches a live revision (revisions start at 1),
            // returns observed if a concurrent PUT just appeared, and preserves
            // UncertainMutation semantics on lost transport replies.
            let (_, observed) = store
                .conditional_delete_revision(object_key.clone(), 0)
                .await
                .map_err(|err| delete_mutation_failure(&ObjectMetadataError::from(err)))?;
            let Some(value) = observed else {
                return Ok(());
            };
            selected = Some(decode_observed_object(bucket_id, key, &value)?);
            continue;
        };

        // Multipart-composed objects retain replayable `Publishing` session
        // authority in Chunk-KV; do not physically reclaim their part locations
        // until multipart session retirement fencing retires that authority.
        if !is_multipart_checksum(&current.record.checksum, &current.record.etag) {
            persist_or_refresh_cleanup_record(store, tenant, bucket_id, key, &current, grace_ms, metrics)
                .await?;
        }

        let (applied, observed) = store
            .conditional_delete_revision(object_key.clone(), current.revision)
            .await
            .map_err(|err| delete_mutation_failure(&ObjectMetadataError::from(err)))?;
        if applied {
            return Ok(());
        }
        let Some(value) = observed else {
            return Ok(());
        };
        selected = Some(decode_observed_object(bucket_id, key, &value)?);
    }

    // Under sustained concurrent overwrite storms on the same key, fall back to
    // unconditional delete so foreground DELETE always converges.
    store
        .delete_idempotent(object_key)
        .await
        .map_err(|err| delete_mutation_failure(&ObjectMetadataError::from(err)))?;
    Ok(())
}

fn decode_observed_object(
    bucket_id: BucketId,
    key: &[u8],
    value: &crowdb_protocol::chunk_kv::RpcValue,
) -> Result<SelectedObject, DeleteObjectFailure> {
    let record = ObjectRecord::decode(&value.value)
        .map_err(|err| DeleteObjectFailure::Error(object_error(&ObjectMetadataError::from(err))))?;
    if record.bucket_id != bucket_id || record.key != key {
        return Err(DeleteObjectFailure::Error(object_error(
            &ObjectMetadataError::Record(MetadataRecordError::Invalid),
        )));
    }
    Ok(SelectedObject {
        record,
        revision: value.revision,
    })
}

async fn persist_or_refresh_cleanup_record(
    store: &ChunkKvMetadataStore,
    tenant: &TenantId,
    bucket_id: BucketId,
    key: &[u8],
    selected: &SelectedObject,
    grace_ms: u64,
    metrics: Option<&S3Metrics>,
) -> Result<(), DeleteObjectFailure> {
    let locations = match retrieval::object_locations(&selected.record) {
        Ok(locations) if !locations.is_empty() => locations,
        Ok(_) => return Ok(()),
        Err(error) => {
            tracing::warn!(%error, "S3 delete skipped cleanup record for undecodable data_reference");
            if let Some(metrics) = metrics {
                metrics.fail_cleanup(1);
            }
            return Ok(());
        }
    };
    let now_ms = unix_millis();
    let fresh = CleanupRecord::new_pending(
        bucket_id,
        key.to_vec(),
        selected.revision,
        selected.record.etag.clone(),
        locations,
        now_ms,
        grace_ms,
    );
    let encoded = match fresh.encode() {
        Ok(bytes) => bytes,
        Err(error) => {
            tracing::warn!(%error, "S3 delete could not encode cleanup record");
            if let Some(metrics) = metrics {
                metrics.fail_cleanup(1);
            }
            return Ok(());
        }
    };
    let cleanup_key = MetadataKey::cleanup_record(tenant, bucket_id, &fresh.cleanup_id);
    for _ in 0..MAX_RECORD_REFRESH_ATTEMPTS {
        match store
            .put_if_absent(cleanup_key.clone(), encoded.clone())
            .await
            .map_err(|err| DeleteObjectFailure::Error(object_error(&ObjectMetadataError::from(err))))?
        {
            PutIfAbsentOutcome::Inserted { .. } => {
                if let Some(metrics) = metrics {
                    metrics.enqueue_durable_cleanup(1);
                    metrics.record_cleanup_logical_garbage_bytes(fresh.logical_bytes);
                }
                return Ok(());
            }
            PutIfAbsentOutcome::Existing(mut existing) => {
                // Refresh `eligible_at_ms` and bump the KV revision so a stale
                // pre-crash record cannot bypass the grace window OR race with
                // `S3CleanupSweep`'s live-cancellation conditional delete.
                for _ in 0..MAX_RECORD_REFRESH_ATTEMPTS {
                    let Ok(mut record) = CleanupRecord::decode_for_key(tenant, &cleanup_key, &existing.value)
                    else {
                        return Ok(());
                    };
                    if record.state != CleanupState::Pending {
                        return Ok(());
                    }
                    let target_eligible = unix_millis().saturating_add(grace_ms);
                    record.eligible_at_ms = record.eligible_at_ms.max(target_eligible);
                    record.revision = record.revision.saturating_add(1);
                    let Ok(updated_bytes) = record.encode() else {
                        return Ok(());
                    };
                    let (applied, observed) = store
                        .compare_exchange_observed(cleanup_key.clone(), existing.value, updated_bytes)
                        .await
                        .map_err(|err| {
                            DeleteObjectFailure::Error(object_error(&ObjectMetadataError::from(err)))
                        })?;
                    if applied {
                        return Ok(());
                    }
                    match observed {
                        Some(newer) => existing = newer,
                        None => break,
                    }
                }
            }
        }
    }
    Ok(())
}

fn delete_mutation_failure(error: &ObjectMetadataError) -> DeleteObjectFailure {
    if matches!(
        error,
        ObjectMetadataError::Store(MetadataStoreError::Client(
            crowdb_chunk_kv_client::ClientError::Deadline | crowdb_chunk_kv_client::ClientError::Transport(_)
        ))
    ) {
        DeleteObjectFailure::Uncertain
    } else {
        DeleteObjectFailure::Error(object_error(error))
    }
}

struct BucketCursor {
    id: BucketId,
    after: Option<Vec<u8>>,
}

/// Summary of one bounded [`S3CleanupSweep::step`] invocation.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CleanupSweepStep {
    pub examined: usize,
    pub completed: usize,
    pub deferred: usize,
    pub quarantined: usize,
    pub cancelled_live: usize,
    pub completed_bytes: u64,
    pub more: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum CleanupSweepError {
    #[error(transparent)]
    Bucket(#[from] BucketError),
    #[error(transparent)]
    Store(#[from] MetadataStoreError),
    #[error("S3 cleanup step exceeded its local work budget")]
    WorkLimit,
    #[error("oversized bucket discovery row retained for later rounds")]
    OversizedBucketRow,
}

/// Stateless, bounded tenant-wide S3 deleted-object cleanup scanner.
pub struct S3CleanupSweep {
    store: Arc<ChunkKvMetadataStore>,
    tenant: TenantId,
    reclaimer: Arc<dyn RangeReclaimer>,
    config: S3CleanupConfig,
    metrics: Option<Arc<S3Metrics>>,
    bucket_start: Option<Vec<u8>>,
    current: Option<BucketCursor>,
    scanning_records: bool,
}

impl S3CleanupSweep {
    #[must_use]
    pub fn new(
        store: Arc<ChunkKvMetadataStore>,
        tenant: TenantId,
        reclaimer: Arc<dyn RangeReclaimer>,
        config: S3CleanupConfig,
    ) -> Self {
        Self {
            store,
            tenant,
            reclaimer,
            config,
            metrics: None,
            bucket_start: None,
            current: None,
            scanning_records: false,
        }
    }

    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<S3Metrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Processes one bucket hint or one bounded cleanup-record page.
    ///
    /// # Errors
    /// Retains forward cursor progress across corrupt rows or transient errors.
    pub async fn step(&mut self, now_ms: u64) -> Result<CleanupSweepStep, CleanupSweepError> {
        if self.scanning_records {
            self.current = None;
            self.scanning_records = false;
        }
        let timeout = Duration::from_millis(self.config.step_timeout_ms.max(1));
        if let Ok(result) = tokio::time::timeout(timeout, self.advance(now_ms)).await {
            result
        } else {
            if self.scanning_records {
                self.current = None;
                self.scanning_records = false;
            }
            Err(CleanupSweepError::WorkLimit)
        }
    }

    async fn advance(&mut self, now_ms: u64) -> Result<CleanupSweepStep, CleanupSweepError> {
        if self.current.is_some() {
            return self.advance_bucket_records(now_ms).await;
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
            .scan_one_observed(start, end, MAX_CLEANUP_SCAN_BYTES)
            .await
            .map_err(BucketError::from)?;
        let page = match page {
            MultiScanOutcome::Page(page) => page,
            MultiScanOutcome::OversizedRow { key } => {
                self.observe_hint(&key)?;
                return Err(CleanupSweepError::OversizedBucketRow);
            }
        };
        let Some(item) = page.items.into_iter().next() else {
            return Ok(self.finish_round());
        };
        self.observe_hint(&item.key)?;
        Ok(CleanupSweepStep {
            more: true,
            ..CleanupSweepStep::default()
        })
    }

    fn finish_round(&mut self) -> CleanupSweepStep {
        self.bucket_start = None;
        CleanupSweepStep {
            more: false,
            ..CleanupSweepStep::default()
        }
    }

    fn observe_hint(&mut self, key: &[u8]) -> Result<(), CleanupSweepError> {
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
        self.current = Some(BucketCursor { id, after: None });
        Ok(())
    }

    async fn advance_bucket_records(&mut self, now_ms: u64) -> Result<CleanupSweepStep, CleanupSweepError> {
        let current = self.current.as_ref().expect("bucket selected");
        let bucket = current.id;
        let start = after_key(current.after.as_deref(), || {
            MetadataKey::cleanup_prefix(&self.tenant, bucket)
        });
        let limit = self.config.max_items_per_step.max(1);
        self.scanning_records = true;
        let result = self
            .store
            .scan_page(
                start,
                MetadataKey::cleanup_end(&self.tenant, bucket),
                limit,
                MAX_CLEANUP_SCAN_BYTES,
                None,
            )
            .await;
        self.scanning_records = false;
        let page = match result {
            Ok(page) => page,
            Err(error) => {
                self.current = None;
                return Err(error.into());
            }
        };
        let mut step = CleanupSweepStep {
            more: true,
            ..CleanupSweepStep::default()
        };
        for item in page.items {
            self.current.as_mut().expect("bucket remains selected").after = Some(item.key.clone());
            self.process_item(item, now_ms, &mut step).await?;
        }
        if page.continuation.is_none() {
            self.current = None;
        }
        Ok(step)
    }

    async fn process_item(
        &self,
        item: crowdb_protocol::chunk_kv::RpcValue,
        now_ms: u64,
        step: &mut CleanupSweepStep,
    ) -> Result<(), CleanupSweepError> {
        let Ok(mut record) = CleanupRecord::decode_for_key(&self.tenant, &item.key, &item.value) else {
            return Ok(());
        };
        if record.state != CleanupState::Pending {
            return Ok(());
        }
        step.examined += 1;
        if now_ms < record.eligible_at_ms {
            return Ok(());
        }
        // Defensively quarantine any multipart-etag record rather than reclaiming
        // part locations still reachable via replayable `Publishing` sessions.
        if record.etag.contains('-') {
            if self
                .quarantine_record(
                    &item.key,
                    &item.value,
                    &mut record,
                    now_ms,
                    "multipart object reclamation requires session retirement fence",
                )
                .await?
            {
                step.quarantined += 1;
            }
            return Ok(());
        }
        // Verify authoritative liveness before touching physical storage.
        match object::head_versioned(&self.store, &self.tenant, record.bucket_id, &record.object_key).await {
            Ok(Some(live)) if live.revision == record.object_revision => {
                let (applied, _) = self
                    .store
                    .conditional_delete_revision(item.key, item.revision)
                    .await?;
                if applied {
                    if let Some(metrics) = &self.metrics {
                        metrics.cancel_durable_cleanup(1);
                    }
                    step.cancelled_live += 1;
                }
                return Ok(());
            }
            Ok(Some(live)) if live.revision < record.object_revision => {
                if self
                    .quarantine_record(
                        &item.key,
                        &item.value,
                        &mut record,
                        now_ms,
                        "object revision regressed below cleanup record",
                    )
                    .await?
                {
                    step.quarantined += 1;
                }
                return Ok(());
            }
            Ok(Some(live)) => {
                let Ok(live_locs) = retrieval::object_locations(&live.record) else {
                    self.defer_or_quarantine(
                        &item.key,
                        &item.value,
                        &mut record,
                        now_ms,
                        "live object data_reference undecodable past retry budget",
                        step,
                    )
                    .await?;
                    return Ok(());
                };
                if locations_overlap(&live_locs, &record.locations) {
                    if self
                        .quarantine_record(
                            &item.key,
                            &item.value,
                            &mut record,
                            now_ms,
                            "cleanup location overlaps active object generation",
                        )
                        .await?
                    {
                        step.quarantined += 1;
                    }
                    return Ok(());
                }
            }
            Ok(None) => {}
            Err(_) => {
                step.deferred += 1;
                return Ok(());
            }
        }
        self.reclaim_record(item.key, item.value, record, now_ms, step)
            .await
    }

    async fn reclaim_record(
        &self,
        key: Vec<u8>,
        mut expected_bytes: Vec<u8>,
        mut record: CleanupRecord,
        now_ms: u64,
        step: &mut CleanupSweepStep,
    ) -> Result<(), CleanupSweepError> {
        if let Some(metrics) = &self.metrics {
            if record.attempts == 0 {
                metrics.record_cleanup_eligible_bytes(record.remaining_bytes());
            } else {
                metrics.observe_cleanup_retry_age_ms(now_ms.saturating_sub(record.deleted_at_ms));
            }
        }

        while let Some(loc) = record.locations.get(record.next_location as usize).cloned() {
            if let Some(reason) = validate_s3_location(&loc) {
                if self
                    .quarantine_record(&key, &expected_bytes, &mut record, now_ms, reason)
                    .await?
                {
                    step.quarantined += 1;
                }
                return Ok(());
            }
            match self.reclaimer.reclaim(&loc).await {
                Ok(ReclaimOutcome::Accepted) => {
                    record.next_location = record.next_location.saturating_add(1);
                    record.revision = record.revision.saturating_add(1);
                    if record.next_location as usize == record.locations.len() {
                        record.state = CleanupState::Completed {
                            completed_at_ms: now_ms,
                        };
                    }
                    let encoded = match record.encode() {
                        Ok(bytes) => bytes,
                        Err(error) => {
                            tracing::warn!(%error, "failed to encode advanced S3 cleanup record");
                            if let Some(metrics) = &self.metrics {
                                metrics.fail_cleanup(1);
                            }
                            return Ok(());
                        }
                    };
                    if !self
                        .store
                        .compare_exchange(key.clone(), expected_bytes, encoded.clone())
                        .await?
                    {
                        return Ok(());
                    }
                    expected_bytes = encoded;
                    step.completed_bytes = step.completed_bytes.saturating_add(loc.logical_length);
                    if let Some(metrics) = &self.metrics {
                        metrics.record_cleanup_completed_bytes(loc.logical_length);
                    }
                    if matches!(record.state, CleanupState::Completed { .. }) {
                        if let Some(metrics) = &self.metrics {
                            metrics.complete_durable_cleanup(1);
                        }
                        step.completed += 1;
                        return Ok(());
                    }
                }
                Ok(ReclaimOutcome::Deferred) => {
                    self.defer_or_quarantine(
                        &key,
                        &expected_bytes,
                        &mut record,
                        now_ms,
                        "reclamation deferred past retry budget",
                        step,
                    )
                    .await?;
                    return Ok(());
                }
                Err(ReclaimError::Permanent(reason)) => {
                    if self
                        .quarantine_record(&key, &expected_bytes, &mut record, now_ms, &reason)
                        .await?
                    {
                        step.quarantined += 1;
                    }
                    return Ok(());
                }
                Err(ReclaimError::Transient(_)) => {
                    if let Some(metrics) = &self.metrics {
                        metrics.fail_cleanup(1);
                    }
                    self.defer_or_quarantine(
                        &key,
                        &expected_bytes,
                        &mut record,
                        now_ms,
                        "reclamation transient failures exceeded retry budget",
                        step,
                    )
                    .await?;
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    async fn defer_or_quarantine(
        &self,
        key: &[u8],
        expected_bytes: &[u8],
        record: &mut CleanupRecord,
        now_ms: u64,
        exhausted_reason: &str,
        step: &mut CleanupSweepStep,
    ) -> Result<(), CleanupSweepError> {
        record.attempts = record.attempts.saturating_add(1);
        if record.attempts >= self.config.max_attempts.max(1) {
            if self
                .quarantine_record(key, expected_bytes, record, now_ms, exhausted_reason)
                .await?
            {
                step.quarantined += 1;
            }
            return Ok(());
        }
        let backoff_ms = retry_backoff_ms(record.attempts);
        record.eligible_at_ms = now_ms.saturating_add(backoff_ms);
        record.revision = record.revision.saturating_add(1);
        let encoded = match record.encode() {
            Ok(bytes) => bytes,
            Err(error) => {
                tracing::warn!(%error, "failed to encode deferred S3 cleanup record");
                return Ok(());
            }
        };
        if self
            .store
            .compare_exchange(key.to_vec(), expected_bytes.to_vec(), encoded)
            .await?
        {
            step.deferred += 1;
        }
        Ok(())
    }

    async fn quarantine_record(
        &self,
        key: &[u8],
        expected_bytes: &[u8],
        record: &mut CleanupRecord,
        now_ms: u64,
        reason: &str,
    ) -> Result<bool, CleanupSweepError> {
        record.revision = record.revision.saturating_add(1);
        record.state = CleanupState::Quarantined {
            quarantined_at_ms: now_ms,
            reason: normalize_quarantine_reason(reason),
        };
        let encoded = match record.encode() {
            Ok(bytes) => bytes,
            Err(error) => {
                tracing::warn!(%error, "failed to encode quarantined S3 cleanup record");
                return Ok(false);
            }
        };
        let applied = self
            .store
            .compare_exchange(key.to_vec(), expected_bytes.to_vec(), encoded)
            .await?;
        if applied {
            if let Some(metrics) = &self.metrics {
                metrics.quarantine_cleanup(1);
            }
        }
        Ok(applied)
    }
}

fn validate_s3_location(location: &Location) -> Option<&'static str> {
    let Some(chunk_id) = location.chunk_id.filter(|id| *id != ChunkId::default()) else {
        return Some("cleanup location missing chunk identity");
    };
    if location.length == 0 || location.offset.checked_add(location.length).is_none() {
        return Some("cleanup location has invalid byte range");
    }
    let kind = ChunkType::try_from(i32::from(chunk_id.high.to_be_bytes()[0])).ok();
    if !matches!(kind, Some(ChunkType::S3Shared | ChunkType::S3Dedicated)) {
        return Some("cleanup location chunk type is not S3-owned");
    }
    None
}

fn retry_backoff_ms(attempts: u32) -> u64 {
    let shift = attempts.saturating_sub(1).min(6);
    1_000_u64.saturating_mul(1_u64 << shift).min(60_000)
}

fn after_key(after: Option<&[u8]>, start: impl FnOnce() -> Vec<u8>) -> Vec<u8> {
    after.map_or_else(start, |after| {
        let mut next = after.to_vec();
        next.push(0);
        next
    })
}

fn unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
        })
}
