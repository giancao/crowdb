// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{MembershipOrigin, SplitDefinition, SplitError, SplitName};
use crate::{SnapshotId, SplitRevisionId};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DraftSplit {
    pub name: SplitName,
    pub definition: SplitDefinition,
    pub origin: MembershipOrigin,
}

pub(super) fn validate_definitions(snapshot: SnapshotId, splits: &[DraftSplit]) -> Result<(), SplitError> {
    if splits.len() > 64 {
        return Err(SplitError::Limit);
    }
    let mut names = std::collections::BTreeSet::new();
    for split in splits {
        if !names.insert(&split.name) {
            return Err(SplitError::InvalidRecord);
        }
        split.definition.validate()?;
        if let MembershipOrigin::Inherited(source) = &split.origin {
            SnapshotId::from_bytes(source.snapshot.as_bytes()).map_err(|_| SplitError::InvalidRecord)?;
            SplitRevisionId::from_bytes(source.revision.as_bytes()).map_err(|_| SplitError::InvalidRecord)?;
            if source.snapshot == snapshot {
                return Err(SplitError::InvalidRecord);
            }
        }
    }
    Ok(())
}
