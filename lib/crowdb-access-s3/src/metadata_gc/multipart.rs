// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Multipart session and part-generation metadata GC helpers.

use std::collections::{HashMap, HashSet};

use crowdb_chunk_client::ReclaimOutcome;
use crowdb_protocol::chunk_kv::RpcValue;
use crowdb_protocol::chunkdb::rpc::{ChunkType, Location};
use crowdb_protocol::common::ChunkId;

use super::{after_key, MetadataGcError, MetadataGcStep, S3MetadataGcSweep, MAX_GC_SCAN_BYTES};
use crate::cleanup::ReclaimError;
use crate::metadata::{
    locations_overlap, BucketId, MetadataKey, MultipartPartRecord, MultipartPhase, MultipartSessionRecord,
};
use crate::object;
use crate::retrieval;

const MULTIPART_PAGE_LIMIT: usize = 1_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RowReclaimOutcome {
    Deleted,
    Deferred,
    Quarantined,
}

impl S3MetadataGcSweep {
    pub(super) async fn process_multipart_index(
        &self,
        bucket: BucketId,
        index: RpcValue,
        now_ms: u64,
        step: &mut MetadataGcStep,
    ) -> Result<(), MetadataGcError> {
        if !MetadataKey::matches_multipart_index(&self.tenant, &index.key, &index.value) {
            self.record_quarantined(step, 1);
            return Ok(());
        }
        let Some(session_value) = self.store.get(index.value.clone()).await? else {
            let Some(created_ms) = upload_created_ms_from_index_key(&index.key) else {
                self.record_quarantined(step, 1);
                return Ok(());
            };
            if created_ms == 0
                || now_ms < created_ms.saturating_add(self.config.aborted_multipart_retention_ms)
            {
                self.record_pinned(step, 1);
                return Ok(());
            }
            self.record_reclaimable(step, 1);
            let (applied, _) = self
                .store
                .conditional_delete_revision(index.key, index.revision)
                .await?;
            if applied {
                self.record_freed(step, 1);
            }
            return Ok(());
        };
        let Ok(session) = MultipartSessionRecord::decode_unbound(&session_value.value) else {
            self.record_quarantined(step, 1);
            return Ok(());
        };
        let expected_index = MetadataKey::multipart_upload_index(
            &self.tenant,
            bucket,
            &session.object_key,
            &session.upload_id,
        )
        .ok();
        if session.bucket_id != bucket
            || expected_index.as_deref() != Some(index.key.as_slice())
            || MetadataKey::multipart_session(&self.tenant, bucket, &session.upload_id) != session_value.key
        {
            self.record_quarantined(step, 1);
            return Ok(());
        }
        match session.phase {
            MultipartPhase::Open
            | MultipartPhase::Completing
            | MultipartPhase::Published
            | MultipartPhase::Conflicted => self.record_pinned(step, 1),
            MultipartPhase::Aborted => {
                self.gc_aborted_upload(index, session_value, &session, now_ms, step)
                    .await?;
            }
            MultipartPhase::Publishing => {
                self.record_pinned(step, 1);
                self.gc_unselected_publishing_generations(&session, now_ms, step)
                    .await?;
            }
        }
        Ok(())
    }

    async fn gc_aborted_upload(
        &self,
        index: RpcValue,
        session_value: RpcValue,
        session: &MultipartSessionRecord,
        now_ms: u64,
        step: &mut MetadataGcStep,
    ) -> Result<(), MetadataGcError> {
        let base_cutoff = session.created_ms.max(session.expires_ms);
        if now_ms < base_cutoff.saturating_add(self.config.aborted_multipart_retention_ms) {
            self.record_pinned(step, 1);
            return Ok(());
        }
        let Some(part_rows) = self
            .load_all_bound_part_rows(
                session,
                MetadataKey::multipart_part_prefix(&self.tenant, session.bucket_id, &session.upload_id),
                MetadataKey::multipart_part_end(&self.tenant, session.bucket_id, &session.upload_id),
                false,
                step,
            )
            .await?
        else {
            return Ok(());
        };
        let Some(gen_rows) = self
            .load_all_bound_part_rows(
                session,
                MetadataKey::multipart_generation_prefix(&self.tenant, session.bucket_id, &session.upload_id),
                MetadataKey::multipart_generation_end(&self.tenant, session.bucket_id, &session.upload_id),
                true,
                step,
            )
            .await?
        else {
            return Ok(());
        };

        let mut last_activity_ms = base_cutoff;
        for (_, part) in part_rows.iter().chain(gen_rows.iter()) {
            last_activity_ms = last_activity_ms.max(part.modified_ms);
        }
        if now_ms < last_activity_ms.saturating_add(self.config.aborted_multipart_retention_ms) {
            self.record_pinned(step, 1);
            return Ok(());
        }

        let Some(live_locs) = self
            .load_live_object_locations(session.bucket_id, &session.object_key)
            .await?
        else {
            self.record_pinned(step, 1);
            return Ok(());
        };
        let protected = index_locations_by_chunk(&live_locs);
        let mut accepted_locs = HashSet::new();
        let mut all_removed = true;
        for (row, part) in part_rows.into_iter().chain(gen_rows) {
            match self
                .reclaim_and_delete_part_row(&row, &part, &protected, &mut accepted_locs, step)
                .await?
            {
                RowReclaimOutcome::Deleted => {}
                RowReclaimOutcome::Deferred => all_removed = false,
                RowReclaimOutcome::Quarantined => return Ok(()),
            }
        }
        if !all_removed {
            return Ok(());
        }
        self.record_reclaimable(step, 1);
        let (session_deleted, observed_session) = self
            .store
            .conditional_delete_revision(session_value.key, session_value.revision)
            .await?;
        if session_deleted {
            self.record_freed(step, 1);
        }
        if session_deleted || observed_session.is_none() {
            self.record_reclaimable(step, 1);
            let (index_deleted, _) = self
                .store
                .conditional_delete_revision(index.key, index.revision)
                .await?;
            if index_deleted {
                self.record_freed(step, 1);
            }
        }
        Ok(())
    }

    async fn gc_unselected_publishing_generations(
        &self,
        session: &MultipartSessionRecord,
        now_ms: u64,
        step: &mut MetadataGcStep,
    ) -> Result<(), MetadataGcError> {
        let Some(selection) = &session.selection else {
            return Ok(());
        };
        let selected_digests: HashMap<(u16, u64), [u8; 32]> = selection
            .iter()
            .map(|entry| ((entry.number, entry.revision), entry.digest))
            .collect();
        let Some(all_gens) = self
            .load_all_bound_part_rows(
                session,
                MetadataKey::multipart_generation_prefix(&self.tenant, session.bucket_id, &session.upload_id),
                MetadataKey::multipart_generation_end(&self.tenant, session.bucket_id, &session.upload_id),
                true,
                step,
            )
            .await?
        else {
            return Ok(());
        };

        let mut selected_locs = Vec::new();
        let mut matched_selected = 0usize;
        let mut expired_unselected = Vec::new();
        for (row, part) in all_gens {
            if let Some(&expected_digest) = selected_digests.get(&(part.number, part.revision)) {
                if part.selection_digest().ok() != Some(expected_digest) {
                    self.record_quarantined(step, 1);
                    return Ok(());
                }
                matched_selected += 1;
                self.record_pinned(step, 1);
                selected_locs.extend(part.locations);
            } else if now_ms
                < part
                    .modified_ms
                    .saturating_add(self.config.aborted_multipart_retention_ms)
            {
                self.record_pinned(step, 1);
            } else {
                expired_unselected.push((row, part));
            }
        }
        if expired_unselected.is_empty() {
            return Ok(());
        }
        if matched_selected != selected_digests.len() {
            self.record_quarantined(step, 1);
            return Ok(());
        }
        let Some(live_locs) = self
            .load_live_object_locations(session.bucket_id, &session.object_key)
            .await?
        else {
            return Ok(());
        };
        selected_locs.extend(live_locs);
        let protected = index_locations_by_chunk(&selected_locs);
        let mut accepted_locs = HashSet::new();
        for (row, part) in expired_unselected {
            let _ = self
                .reclaim_and_delete_part_row(&row, &part, &protected, &mut accepted_locs, step)
                .await?;
        }
        Ok(())
    }

    async fn load_all_bound_part_rows(
        &self,
        session: &MultipartSessionRecord,
        prefix: Vec<u8>,
        end: Vec<u8>,
        is_generation: bool,
        step: &mut MetadataGcStep,
    ) -> Result<Option<Vec<(RpcValue, MultipartPartRecord)>>, MetadataGcError> {
        let mut cursor = prefix;
        let mut rows = Vec::new();
        loop {
            let page = self
                .store
                .scan_page(cursor, end.clone(), MULTIPART_PAGE_LIMIT, MAX_GC_SCAN_BYTES, None)
                .await?;
            let last_key = page.items.last().map(|item| item.key.clone());
            for row in page.items {
                let Some(part) = self.decode_bound_part(session, &row, is_generation) else {
                    self.record_quarantined(step, 1);
                    return Ok(None);
                };
                rows.push((row, part));
            }
            if page.continuation.is_none() {
                break;
            }
            let Some(last_key) = last_key else {
                break;
            };
            cursor = after_key(Some(&last_key), Vec::new);
        }
        Ok(Some(rows))
    }

    fn decode_bound_part(
        &self,
        session: &MultipartSessionRecord,
        row: &RpcValue,
        is_generation: bool,
    ) -> Option<MultipartPartRecord> {
        let part = MultipartPartRecord::decode_unbound(&row.value).ok()?;
        if part.bucket_id != session.bucket_id || part.upload_id != session.upload_id {
            return None;
        }
        let expected_key = if is_generation {
            MetadataKey::multipart_part_generation(
                &self.tenant,
                session.bucket_id,
                &session.upload_id,
                part.number,
                part.revision,
            )
            .ok()?
        } else {
            MetadataKey::multipart_part(&self.tenant, session.bucket_id, &session.upload_id, part.number)
                .ok()?
        };
        (expected_key == row.key).then_some(part)
    }

    async fn reclaim_and_delete_part_row(
        &self,
        row: &RpcValue,
        part: &MultipartPartRecord,
        protected: &ProtectedLocationIndex,
        accepted_locs: &mut HashSet<LocationKey>,
        step: &mut MetadataGcStep,
    ) -> Result<RowReclaimOutcome, MetadataGcError> {
        if protected.overlaps(&part.locations) {
            self.record_quarantined(step, 1);
            return Ok(RowReclaimOutcome::Quarantined);
        }
        for loc in &part.locations {
            if !is_valid_s3_location(loc) {
                self.record_quarantined(step, 1);
                return Ok(RowReclaimOutcome::Quarantined);
            }
            let dedup_key = LocationKey::from_location(loc);
            if accepted_locs.contains(&dedup_key) {
                continue;
            }
            match self.reclaimer.reclaim(loc).await {
                Ok(ReclaimOutcome::Accepted) => {
                    accepted_locs.insert(dedup_key);
                }
                Ok(ReclaimOutcome::Deferred) | Err(ReclaimError::Transient(_)) => {
                    return Ok(RowReclaimOutcome::Deferred);
                }
                Err(ReclaimError::Permanent(_)) => {
                    self.record_quarantined(step, 1);
                    return Ok(RowReclaimOutcome::Quarantined);
                }
            }
        }
        self.record_reclaimable(step, 1);
        let (applied, _) = self
            .store
            .conditional_delete_revision(row.key.clone(), row.revision)
            .await?;
        if applied {
            self.record_freed(step, 1);
            Ok(RowReclaimOutcome::Deleted)
        } else {
            Ok(RowReclaimOutcome::Deferred)
        }
    }

    async fn load_live_object_locations(
        &self,
        bucket_id: BucketId,
        object_key: &[u8],
    ) -> Result<Option<Vec<Location>>, MetadataGcError> {
        match object::head_versioned(&self.store, &self.tenant, bucket_id, object_key).await {
            Ok(None) => Ok(Some(Vec::new())),
            Ok(Some(live)) => Ok(retrieval::object_locations(&live.record).ok()),
            Err(_) => Ok(None),
        }
    }
}

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
struct LocationKey {
    chunk_high: u64,
    chunk_low: u64,
    offset: u64,
    length: u64,
    padding_length: u32,
}

impl LocationKey {
    fn from_location(loc: &Location) -> Self {
        let id = loc.chunk_id.unwrap_or_default();
        Self {
            chunk_high: id.high,
            chunk_low: id.low,
            offset: loc.offset,
            length: loc.length,
            padding_length: loc.padding_length,
        }
    }
}

struct ProtectedLocationIndex {
    has_unkeyed: bool,
    by_chunk: HashMap<ChunkId, Vec<Location>>,
}

impl ProtectedLocationIndex {
    fn overlaps(&self, candidates: &[Location]) -> bool {
        if self.has_unkeyed && !candidates.is_empty() {
            return true;
        }
        for loc in candidates {
            let Some(chunk_id) = loc.chunk_id else {
                return true;
            };
            if let Some(existing) = self.by_chunk.get(&chunk_id) {
                if locations_overlap(existing, std::slice::from_ref(loc)) {
                    return true;
                }
            }
        }
        false
    }
}

fn index_locations_by_chunk(locations: &[Location]) -> ProtectedLocationIndex {
    let mut has_unkeyed = false;
    let mut by_chunk: HashMap<ChunkId, Vec<Location>> = HashMap::new();
    for loc in locations {
        if let Some(chunk_id) = loc.chunk_id {
            by_chunk.entry(chunk_id).or_default().push(loc.clone());
        } else {
            has_unkeyed = true;
        }
    }
    ProtectedLocationIndex {
        has_unkeyed,
        by_chunk,
    }
}

fn upload_created_ms_from_index_key(key: &[u8]) -> Option<u64> {
    if key.len() < 16 {
        return None;
    }
    let upload_id = &key[key.len() - 16..];
    let bytes: [u8; 8] = upload_id[..8].try_into().ok()?;
    Some(u64::from_be_bytes(bytes))
}

fn is_valid_s3_location(location: &Location) -> bool {
    let Some(chunk_id) = location.chunk_id.filter(|id| *id != ChunkId::default()) else {
        return false;
    };
    if location.length == 0 || location.offset.checked_add(location.length).is_none() {
        return false;
    }
    let kind = ChunkType::try_from(i32::from(chunk_id.high.to_be_bytes()[0])).ok();
    matches!(kind, Some(ChunkType::S3Shared | ChunkType::S3Dedicated))
}
