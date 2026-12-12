// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::SplitLifecycleError;
use crate::{CasOutcome, DatasetAuthority, MetadataScanBudget, ReadCancellation, StoredValue};
use std::time::Duration;

impl DatasetAuthority {
    pub(super) async fn split_state_get(
        &self,
        key: &[u8],
    ) -> Result<Option<StoredValue>, SplitLifecycleError> {
        Ok(tokio::time::timeout(
            Duration::from_secs(2),
            self.store.get_bounded(
                key,
                MetadataScanBudget {
                    items: 1,
                    bytes: super::retirement::resource::RESOURCE_CAP + 64 * 1024,
                    timeout: Duration::from_secs(2),
                },
                &ReadCancellation::new(),
            ),
        )
        .await
        .map_err(|_| SplitLifecycleError::Limit)??)
    }
    pub(super) async fn put_split_state(&self, key: &[u8], bytes: &[u8]) -> Result<(), SplitLifecycleError> {
        match self.store.compare_exchange(key, None, bytes).await? {
            CasOutcome::Applied(_) => Ok(()),
            CasOutcome::Conflict(Some(value)) if value.bytes == bytes => Ok(()),
            CasOutcome::Conflict(_) => Err(SplitLifecycleError::Conflict),
        }
    }
}
