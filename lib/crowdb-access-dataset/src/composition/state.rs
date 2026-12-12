// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::CompositionError;
use crate::{
    split::{DraftSplit, MembershipOrigin},
    AuthorityError, MetadataScanBudget,
};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub(super) fn budget() -> MetadataScanBudget {
    MetadataScanBudget {
        items: 20,
        bytes: 1024 * 1024,
        timeout: Duration::from_secs(2),
    }
}
pub(super) fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
pub(super) fn validate_schema(schema: &crate::SchemaRecord) -> Result<(), CompositionError> {
    if schema.fields.len() > 256 || schema.fields.iter().any(|f| f.name.len() > 1024) {
        return Err(CompositionError::Limit);
    }
    crate::ManifestRecord {
        version: 1,
        snapshot: crate::SnapshotId::random(),
        schema: schema.clone(),
        samples: vec![],
    }
    .validate()
    .map_err(AuthorityError::from)?;
    Ok(())
}
pub(super) fn validate_splits(splits: &[DraftSplit]) -> Result<(), CompositionError> {
    if splits.len() > 64 {
        return Err(CompositionError::Limit);
    }
    let mut names = std::collections::BTreeSet::new();
    for split in splits {
        if !names.insert(&split.name) {
            return Err(CompositionError::Conflict);
        }
        split.definition.validate()?;
        if let MembershipOrigin::Inherited(source) = &split.origin {
            crate::SnapshotId::from_bytes(source.snapshot.as_bytes()).map_err(AuthorityError::from)?;
            crate::SplitRevisionId::from_bytes(source.revision.as_bytes()).map_err(AuthorityError::from)?;
        }
    }
    Ok(())
}
