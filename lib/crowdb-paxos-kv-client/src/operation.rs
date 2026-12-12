// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The membership operation of a group, recorded in Group 0.
//!
//! A console submits an operation and leaves; the leader of Group 0 carries
//! it out and writes into the record how far it is. Every write is
//! conditional on the revision that was read, so a group has one operation
//! in progress and a party that lost a write knows that another holds the
//! record.

mod deletion;
pub use deletion::GroupDeletion;
use deletion::{Admission, Locations, Record};

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

use crowdb_protocol::key::{KvGroupKey, KvGroupMembersKey, KvGroupOperationKey, TextKey};
use crowdb_protocol::kv_membership::{
    GroupMembership, GroupMembershipState, GroupOperation, GroupOperationKind, GroupOperationState,
};

use crate::{Error, GetOutcome, PaxosKvClient, ReadMode, Result, ScanOutcome};

/// An operation record and the Group 0 revision it was read or written at.
#[derive(Clone, Debug)]
pub struct GroupOperationSnapshot {
    submission_id: Uuid,
    record: GroupOperation,
    revision: u64,
    unconfirmed: Locations,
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
        self.stored(store_id, group_id)
            .await?
            .map(|stored| deletion::membership(store_id, group_id, stored))
            .transpose()
    }

    /// The operation of every group that has one, in progress or ended.
    ///
    /// # Errors
    /// Returns transport and decoding errors.
    pub async fn list(&self) -> Result<Vec<GroupOperation>> {
        self.membership_records()
            .await
            .map(|rows| rows.into_iter().map(|(record, _)| record).collect())
    }

    pub(crate) async fn cleanup_candidates(&self) -> Result<Vec<GroupOperationSnapshot>> {
        let mut candidates = Vec::new();
        for (operation, pending) in self.membership_records().await? {
            if !pending.is_empty() && !operation.state.in_progress() {
                if let Some(snapshot) = self.read(operation.store_id, operation.group_id).await? {
                    if !snapshot.record.state.in_progress() && !snapshot.unconfirmed.is_empty() {
                        candidates.push(snapshot);
                    }
                }
            }
        }
        Ok(candidates)
    }

    pub(crate) async fn confirm_absence(
        &self,
        snapshot: &GroupOperationSnapshot,
        present: impl Fn(u64, u64) -> bool,
    ) -> Result<()> {
        let mut pending = snapshot.unconfirmed.clone();
        pending.retain(|&(node, replica)| present(node, replica));
        if pending != snapshot.unconfirmed {
            self.write(
                snapshot.submission_id,
                snapshot.record.clone(),
                pending,
                snapshot.revision,
                None,
            )
            .await?;
        }
        Ok(())
    }

    async fn membership_records(&self) -> Result<Vec<(GroupOperation, Locations)>> {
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
                if let Record::Membership {
                    operation,
                    unconfirmed_replicas,
                    ..
                } = decode(&String::from_utf8_lossy(key), value)?
                {
                    records.push((operation, unconfirmed_replicas));
                }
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
        let group = self.admission(store_id, group_id).await?;
        let previous = self.read(store_id, group_id).await?;
        if previous
            .as_ref()
            .is_some_and(|previous| previous.record.state.in_progress())
        {
            return Err(conflict(store_id, group_id, "an operation is in progress"));
        }
        self.record((store_id, group_id), previous, kind, &group).await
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
        let group = self.admission(store_id, group_id).await?;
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
        self.record((store_id, group_id), previous, kind, &group).await
    }

    /// Write the record of a new operation of the group over `previous`.
    async fn record(
        &self,
        (store_id, group_id): (u64, u64),
        previous: Option<GroupOperationSnapshot>,
        kind: GroupOperationKind,
        group: &Admission,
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
        let before = previous.as_ref().map(|op| op.revision);
        let mut pending = previous.map_or_else(Locations::new, |op| op.unconfirmed);
        if let GroupOperationKind::RemoveReplica {
            replica_id,
            unreachable: true,
        } = kind
        {
            let membership = crate::GroupMembershipClient::from_shared(self.kv.clone())
                .read(store_id, group_id)
                .await?;
            if let Some(current) = membership {
                let record = current.record();
                let previous = match &record.installation {
                    GroupMembershipState::Installing { previous_members } => previous_members.as_slice(),
                    GroupMembershipState::Ready => &[],
                };
                if let Some(member) = record
                    .members
                    .iter()
                    .chain(previous)
                    .find(|m| m.replica_id == replica_id)
                {
                    pending.insert((member.node_id, replica_id));
                }
            } else if let Some(replica) = crate::CrowdbSysmdClient::from_shared(self.kv.clone())
                .get_replica(store_id, group_id, replica_id)
                .await?
            {
                pending.insert((replica.node_id, replica_id));
            }
        }
        let submission_id = Uuid::new_v4();
        let operation_id = record.id;
        match self
            .write(
                submission_id,
                record,
                pending,
                before.unwrap_or(0),
                before.is_none().then_some(group),
            )
            .await
        {
            // A concurrent submit can propose the same operation number and kind.
            // Only this submission's token proves its CAS took effect, even after a claim.
            Err(Error::OutcomeUnknown) => tokio::time::timeout(
                Duration::from_secs(30),
                self.confirm_submission(store_id, group_id, operation_id, submission_id),
            )
            .await
            .unwrap_or(Err(Error::OutcomeUnknown)),
            result => result,
        }
    }

    /// Only read after an ambiguous CAS. The current leader may need to regain
    /// its quorum lease before it can prove which submission was recorded.
    async fn confirm_submission(
        &self,
        store_id: u64,
        group_id: u64,
        operation_id: u64,
        submission_id: Uuid,
    ) -> Result<GroupOperationSnapshot> {
        let mut attempts = 0;
        let mut delay = self.kv.retry.backoff_base;
        loop {
            match self.stored_with_attempts(store_id, group_id, &mut attempts).await {
                Ok(Some(stored)) => match deletion::membership(store_id, group_id, stored) {
                    Ok(found) if found.submission_id == submission_id => return Ok(found),
                    Ok(found) if found.record.id < operation_id => {}
                    // A newer submission or deletion may have replaced ours.
                    _ => break,
                },
                Ok(None)
                | Err(Error::NoLeader { .. } | Error::NotLeader { .. } | Error::Transport { .. }) => {}
                Err(_) => break,
            }
            let Ok(next) = self.kv.count_other(attempts, "submission not yet visible") else {
                break;
            };
            attempts = next;
            self.kv.wait_for_backoff(&mut delay).await;
        }
        Err(Error::OutcomeUnknown)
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
        let mut pending = current.unconfirmed.clone();
        if matches!(
            record.kind,
            GroupOperationKind::AddReplica { .. } | GroupOperationKind::ReplaceReplica { .. }
        ) {
            if let Some(location) = record.node_id.zip(record.replica_id) {
                if record.state == GroupOperationState::Succeeded {
                    pending.remove(&location);
                } else if record.replica_id != current.record.replica_id {
                    pending.insert(location);
                }
            }
        }
        self.write(current.submission_id, record, pending, current.revision, None)
            .await
    }

    /// Ask for the operation in progress to be cancelled. Its executor
    /// rolls it back when it sees the request.
    /// Retries a concurrent update only while it can still target the same operation.
    ///
    /// # Errors
    /// No operation in progress, a stopped one, and one whose change is
    /// recorded as `Installing` return a conflict: a recorded change only
    /// goes forward.
    pub async fn cancel(&self, store_id: u64, group_id: u64) -> Result<GroupOperationSnapshot> {
        // Operation IDs start over if the group is deleted and recreated.
        let group_revision = self.group_revision(store_id, group_id).await?;
        let mut current = self.in_progress(store_id, group_id).await?;
        let operation_id = current.record.id;
        let mut delays = [10, 20, 40, 80, 160].into_iter();
        loop {
            if current.record.state == GroupOperationState::Cancelled {
                return Ok(current);
            }
            if current.record.state == GroupOperationState::Stopped
                || self.installing(store_id, group_id).await?
            {
                return Err(conflict(
                    store_id,
                    group_id,
                    "its membership change is recorded and can only be completed",
                ));
            }
            if current.record.cancel_requested {
                return Ok(current);
            }

            let mut record = current.record.clone();
            record.cancel_requested = true;
            let error = match self.update(&current, record).await {
                Err(error @ (Error::OperationConflict { .. } | Error::OutcomeUnknown)) => error,
                result => return result,
            };
            let Some(delay) = delays.next() else {
                return Err(error);
            };
            tokio::time::sleep(Duration::from_millis(delay)).await;

            let Some(next) = self.read(store_id, group_id).await?.filter(|next| {
                next.record.id == operation_id
                    && (next.record.state.in_progress()
                        || next.record.state == GroupOperationState::Cancelled)
            }) else {
                return Err(error);
            };
            if self.group_revision(store_id, group_id).await? != group_revision {
                return Err(error);
            }
            current = next;
        }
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

    async fn group_revision(&self, store_id: u64, group_id: u64) -> Result<u64> {
        let key = KvGroupKey { store_id, group_id }.to_path();
        match self
            .kv
            .get(0, 0, key.as_bytes(), ReadMode::Linearizable, None)
            .await?
        {
            GetOutcome::Found { revision, .. } => Ok(revision),
            GetOutcome::NotFound => Ok(0),
        }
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

    async fn write(
        &self,
        submission_id: Uuid,
        record: GroupOperation,
        unconfirmed: Locations,
        expected_revision: u64,
        first: Option<&Admission>,
    ) -> Result<GroupOperationSnapshot> {
        let row = Record::Membership {
            submission_id,
            operation: record.clone(),
            unconfirmed_replicas: unconfirmed.clone(),
        };
        let revision = self
            .write_record(record.store_id, record.group_id, &row, expected_revision, first)
            .await?;
        Ok(GroupOperationSnapshot {
            submission_id,
            record,
            revision,
            unconfirmed,
        })
    }
}
