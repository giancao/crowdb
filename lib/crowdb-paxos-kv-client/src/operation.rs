// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The membership operation of a group, recorded in Group 0.
//!
//! A console submits an operation and leaves; the leader of Group 0 carries
//! it out and writes into the record how far it is. Every write is
//! conditional on the revision that was read, so a group has one operation
//! in progress and a party that lost a write knows that another holds the
//! record.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crowdb_protocol::key::{KvGroupMembersKey, KvGroupOperationKey, TextKey};
use crowdb_protocol::kv_membership::{
    GroupMembership, GroupMembershipState, GroupOperation, GroupOperationKind, GroupOperationState,
};

use crate::{Error, GetOutcome, PaxosKvClient, ReadMode, Result, ScanOutcome};

/// An operation record and the Group 0 revision it was read or written at.
#[derive(Clone, Debug)]
pub struct GroupOperationSnapshot {
    record: GroupOperation,
    revision: u64,
}

impl GroupOperationSnapshot {
    #[must_use]
    pub fn record(&self) -> &GroupOperation {
        &self.record
    }

    /// The Group 0 revision of the record: it changes with every write.
    #[must_use]
    pub fn revision(&self) -> u64 {
        self.revision
    }
}

/// Submits, reads and updates the membership operations of groups.
#[derive(Clone)]
pub struct GroupOperationClient {
    kv: Arc<PaxosKvClient>,
}

fn now_unix_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |elapsed| {
        u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
    })
}

fn conflict(store_id: u64, group_id: u64, reason: impl Into<String>) -> Error {
    Error::OperationConflict {
        store_id,
        group_id,
        reason: reason.into(),
    }
}

/// Group 0 takes no operation for its own members.
pub(crate) fn group_zero() -> Error {
    conflict(
        0,
        0,
        "the members of Group 0 change by hand, not by a recorded operation",
    )
}

fn decode<T: serde::de::DeserializeOwned>(key: &str, value: &[u8]) -> Result<T> {
    serde_json::from_slice(value).map_err(|error| Error::SysdataDecode {
        key: key.to_owned(),
        reason: error.to_string(),
    })
}

impl GroupOperationClient {
    #[must_use]
    pub fn from_shared(kv: Arc<PaxosKvClient>) -> Self {
        Self { kv }
    }

    /// The operation of the group: the one in progress, or the last that
    /// ended.
    ///
    /// # Errors
    /// Returns transport and decoding errors.
    pub async fn read(&self, store_id: u64, group_id: u64) -> Result<Option<GroupOperationSnapshot>> {
        let key = KvGroupOperationKey { store_id, group_id }.to_path();
        let GetOutcome::Found { value, revision } = self
            .kv
            .get(0, 0, key.as_bytes(), ReadMode::Linearizable, None)
            .await?
        else {
            return Ok(None);
        };
        let record: GroupOperation = decode(&key, &value)?;
        if record.store_id != store_id || record.group_id != group_id {
            return Err(Error::SysdataDecode {
                key,
                reason: "operation identity differs from key".into(),
            });
        }
        Ok(Some(GroupOperationSnapshot { record, revision }))
    }

    /// The operation of every group that has one, in progress or ended.
    ///
    /// # Errors
    /// Returns transport and decoding errors.
    pub async fn list(&self) -> Result<Vec<GroupOperation>> {
        let prefix = KvGroupOperationKey::prefix_all();
        let mut records = Vec::new();
        let mut start_after: Vec<u8> = Vec::new();
        loop {
            let ScanOutcome { items, truncated, .. } = self
                .kv
                .scan(
                    0,
                    0,
                    prefix.as_bytes(),
                    &start_after,
                    &[],
                    0,
                    ReadMode::Linearizable,
                    None,
                    false,
                    None,
                )
                .await?;
            for (key, value) in &items {
                records.push(decode(&String::from_utf8_lossy(key), value)?);
            }
            match items.last() {
                Some((last, _)) if truncated => start_after = last.to_vec(),
                _ => return Ok(records),
            }
        }
    }

    /// Record an operation for the group. The group takes it only while it
    /// has none in progress; the record of one that ended is replaced.
    ///
    /// # Errors
    /// An operation in progress, a submission that lost to another one, and
    /// Group 0 itself, whose members change by hand, return a conflict.
    pub async fn submit(
        &self,
        store_id: u64,
        group_id: u64,
        kind: GroupOperationKind,
    ) -> Result<GroupOperationSnapshot> {
        if store_id == 0 && group_id == 0 {
            return Err(group_zero());
        }
        let previous = self.read(store_id, group_id).await?;
        if previous
            .as_ref()
            .is_some_and(|previous| previous.record.state.in_progress())
        {
            return Err(conflict(store_id, group_id, "an operation is in progress"));
        }
        self.record((store_id, group_id), previous, kind).await
    }

    /// Record an operation for the group over the one it has in progress,
    /// which is allowed while the membership change of the group is
    /// recorded as `Installing`: such a change only goes forward, and the
    /// operation recorded here completes it first. What the operation it
    /// replaces set out to do is not lost; its own record is. Its executor
    /// finds the record no longer its own and stops.
    ///
    /// # Errors
    /// An operation in progress whose change is not recorded returns a
    /// conflict: it is cancelled first.
    pub async fn supersede(
        &self,
        store_id: u64,
        group_id: u64,
        kind: GroupOperationKind,
    ) -> Result<GroupOperationSnapshot> {
        if store_id == 0 && group_id == 0 {
            return Err(group_zero());
        }
        let previous = self.read(store_id, group_id).await?;
        let in_progress = previous
            .as_ref()
            .is_some_and(|previous| previous.record.state.in_progress());
        if in_progress && !self.installing(store_id, group_id).await? {
            return Err(conflict(
                store_id,
                group_id,
                "an operation is in progress and its change is not recorded yet: cancel it first",
            ));
        }
        self.record((store_id, group_id), previous, kind).await
    }

    /// Write the record of a new operation of the group over `previous`.
    async fn record(
        &self,
        (store_id, group_id): (u64, u64),
        previous: Option<GroupOperationSnapshot>,
        kind: GroupOperationKind,
    ) -> Result<GroupOperationSnapshot> {
        let now = now_unix_ms();
        let record = GroupOperation {
            store_id,
            group_id,
            id: previous.as_ref().map_or(1, |previous| previous.record.id + 1),
            kind,
            state: GroupOperationState::Submitted,
            step: None,
            waiting: String::new(),
            replica_id: match kind {
                GroupOperationKind::RemoveReplica { replica_id, .. } => Some(replica_id),
                GroupOperationKind::AddReplica { .. } | GroupOperationKind::ReplaceReplica { .. } => None,
            },
            node_id: match kind {
                GroupOperationKind::AddReplica { node_id } => Some(node_id),
                GroupOperationKind::RemoveReplica { .. } | GroupOperationKind::ReplaceReplica { .. } => None,
            },
            executor: 0,
            error: None,
            cancel_requested: false,
            submitted_unix_ms: now,
            updated_unix_ms: now,
            finished_unix_ms: None,
        };
        self.write(record, previous.map_or(0, |previous| previous.revision))
            .await
    }

    /// Write `record` over the record `current` was read as. `record` keeps
    /// the identity of `current`.
    ///
    /// # Errors
    /// A record that changed since returns a conflict: another party holds
    /// the operation.
    pub async fn update(
        &self,
        current: &GroupOperationSnapshot,
        mut record: GroupOperation,
    ) -> Result<GroupOperationSnapshot> {
        let (store_id, group_id) = (current.record.store_id, current.record.group_id);
        if (record.store_id, record.group_id, record.id) != (store_id, group_id, current.record.id) {
            return Err(conflict(store_id, group_id, "an update names another operation"));
        }
        record.updated_unix_ms = now_unix_ms();
        self.write(record, current.revision).await
    }

    /// Ask for the operation in progress to be cancelled. Its executor
    /// rolls it back when it sees the request.
    ///
    /// # Errors
    /// No operation in progress, a stopped one, and one whose change is
    /// recorded as `Installing` return a conflict: a recorded change only
    /// goes forward.
    pub async fn cancel(&self, store_id: u64, group_id: u64) -> Result<GroupOperationSnapshot> {
        let current = self.in_progress(store_id, group_id).await?;
        if current.record.state == GroupOperationState::Stopped || self.installing(store_id, group_id).await?
        {
            return Err(conflict(
                store_id,
                group_id,
                "its membership change is recorded and can only be completed",
            ));
        }
        let mut record = current.record.clone();
        record.cancel_requested = true;
        self.update(&current, record).await
    }

    /// Have a stopped operation tried again.
    ///
    /// # Errors
    /// An operation that is not stopped returns a conflict.
    pub async fn retry(&self, store_id: u64, group_id: u64) -> Result<GroupOperationSnapshot> {
        let current = self.in_progress(store_id, group_id).await?;
        if current.record.state != GroupOperationState::Stopped {
            return Err(conflict(store_id, group_id, "the operation is not stopped"));
        }
        let mut record = current.record.clone();
        record.state = GroupOperationState::Submitted;
        record.error = None;
        self.update(&current, record).await
    }

    async fn in_progress(&self, store_id: u64, group_id: u64) -> Result<GroupOperationSnapshot> {
        self.read(store_id, group_id)
            .await?
            .filter(|current| current.record.state.in_progress())
            .ok_or_else(|| conflict(store_id, group_id, "no operation is in progress"))
    }

    /// Whether the membership record of the group is `Installing`.
    async fn installing(&self, store_id: u64, group_id: u64) -> Result<bool> {
        let key = KvGroupMembersKey { store_id, group_id }.to_path();
        let GetOutcome::Found { value, .. } = self
            .kv
            .get(0, 0, key.as_bytes(), ReadMode::Linearizable, None)
            .await?
        else {
            return Ok(false);
        };
        let membership: GroupMembership = decode(&key, &value)?;
        Ok(matches!(
            membership.installation,
            GroupMembershipState::Installing { .. }
        ))
    }

    async fn write(&self, record: GroupOperation, expected_revision: u64) -> Result<GroupOperationSnapshot> {
        let (store_id, group_id) = (record.store_id, record.group_id);
        let key = KvGroupOperationKey { store_id, group_id }.to_path();
        let payload = serde_json::to_vec(&record).map_err(|error| Error::SysdataDecode {
            key: key.clone(),
            reason: error.to_string(),
        })?;
        let outcome = self
            .kv
            .put_cas(0, 0, key.as_bytes(), &payload, expected_revision)
            .await
            .map_err(|error| match error {
                Error::CasFailed { .. } | Error::CasBusy => {
                    conflict(store_id, group_id, "the record changed meanwhile")
                }
                other => other,
            })?;
        Ok(GroupOperationSnapshot {
            record,
            revision: outcome.revision,
        })
    }
}
