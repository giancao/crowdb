// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{
    index,
    preparation::{budget, summary_progress},
    InspectionError, InspectionPreparation, InspectionPreparationLimits, InspectionState,
};
use crate::authority::{decode_manifest, MAX_MANIFEST_BYTES};
use crate::{
    AuthorityError, DatasetAuthority, DatasetIdentity, ManifestRecord, PublicationState, ReadCancellation,
    SnapshotId,
};
use std::time::Duration;

impl DatasetAuthority {
    /// Rebuilds a complete immutable projection from its published Manifest.
    /// Failures leave no progress record; a retry repeats final row writes or reuses the ready root.
    /// # Errors
    /// Rejects unavailable sources, unsupported formats, corruption, cancellation and work limits.
    pub async fn prepare_inspection(
        &self,
        identity: &DatasetIdentity,
        snapshot: SnapshotId,
        limits: InspectionPreparationLimits,
        cancel: &ReadCancellation,
    ) -> Result<InspectionPreparation, InspectionError> {
        limits.validate()?;
        if cancel.is_cancelled() {
            return Err(InspectionError::Cancelled);
        }
        let cancelled = async {
            while !cancel.is_cancelled() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::select! {
            result = tokio::time::timeout(Duration::from_secs(30), self.rebuild_inspection(identity, snapshot, limits, cancel)) => result.map_err(|_| InspectionError::Limit)?,
            () = cancelled => Err(InspectionError::Cancelled),
        }
    }

    async fn rebuild_inspection(
        &self,
        identity: &DatasetIdentity,
        snapshot: SnapshotId,
        limits: InspectionPreparationLimits,
        cancel: &ReadCancellation,
    ) -> Result<InspectionPreparation, InspectionError> {
        self.check_snapshot_readable(identity, snapshot).await?;
        if let Some(summary) = self.read_inspection_summary(identity, snapshot, cancel).await? {
            return Ok(summary_progress(&summary));
        }
        let (parent, manifest) = self
            .load_inspection_manifest(identity, snapshot, limits, cancel)
            .await?;
        let summary = index::summary(parent, &manifest)?;
        if summary.state == InspectionState::Ready {
            self.persist_inspection_rows(identity, &manifest).await?;
        }
        // Rows and discovery indexes precede this immutable readiness root. Cleanup
        // competes on the same keys and a delayed create cannot replace a retired value.
        self.finish_inspection_index(identity, &summary).await?;
        Ok(summary_progress(&summary))
    }

    async fn load_inspection_manifest(
        &self,
        identity: &DatasetIdentity,
        snapshot: SnapshotId,
        limits: InspectionPreparationLimits,
        cancel: &ReadCancellation,
    ) -> Result<(Option<SnapshotId>, ManifestRecord), InspectionError> {
        let stored = self
            .store
            .get_bounded(
                &crate::key::snapshot(identity, snapshot).map_err(AuthorityError::from)?,
                budget(limits.source_bytes),
                cancel,
            )
            .await?
            .ok_or(AuthorityError::SnapshotNotFound)?;
        let record = crate::authority::snapshot_resource::decode_snapshot(&stored.bytes)
            .map_err(|_| InspectionError::Corrupt)?;
        if record.publication.snapshot != snapshot {
            return Err(InspectionError::Corrupt);
        }
        let publication = record.publication;
        publication.validate().map_err(AuthorityError::from)?;
        if publication.state != PublicationState::Published {
            return Err(AuthorityError::SnapshotNotFound.into());
        }
        if publication.manifest.len() > MAX_MANIFEST_BYTES {
            return Err(InspectionError::Limit);
        }
        let mut manifest = decode_manifest(&publication.manifest).map_err(|_| {
            InspectionError::Unsupported("publication does not contain a supported Manifest".into())
        })?;
        manifest.snapshot = snapshot;
        manifest.validate().map_err(AuthorityError::from)?;
        if manifest.samples.is_empty() {
            return Err(InspectionError::Corrupt);
        }
        Ok((publication.parent, manifest))
    }
}
