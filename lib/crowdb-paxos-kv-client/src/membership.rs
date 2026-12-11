// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Group-0 authority for complete membership changes.

use std::sync::Arc;

use crowdb_protocol::key::{KvGroupMembersKey, KvNextReplicaKey, TextKey};
use crowdb_protocol::kv_membership::{
    canonical_members, validate_single_voter_change, GroupMember, GroupMembership, GroupMembershipState,
    FIRST_MEMBERSHIP_EPOCH,
};

use crate::{Error, GetOutcome, PaxosKvClient, ReadMode, Result, ScanOutcome};

/// How often one allocation of a replica id retries its conditional write.
const ALLOCATION_ATTEMPTS: usize = 32;

/// An exact authoritative configuration and its Group-0 CAS revision.
#[derive(Clone, Debug)]
pub struct GroupMembershipSnapshot {
    record: GroupMembership,
    revision: u64,
}

impl GroupMembershipSnapshot {
    #[must_use]
    pub fn record(&self) -> &GroupMembership {
        &self.record
    }
}

/// Shared membership authority; independent UI servers use the same CAS key.
#[derive(Clone)]
pub struct GroupMembershipClient {
    kv: Arc<PaxosKvClient>,
}

impl GroupMembershipClient {
    #[must_use]
    pub fn from_shared(kv: Arc<PaxosKvClient>) -> Self {
        Self { kv }
    }

    /// Read the exact current configuration without consulting legacy records.
    ///
    /// # Errors
    /// Returns transport, decoding or configuration validation errors.
    pub async fn read(&self, store_id: u64, group_id: u64) -> Result<Option<GroupMembershipSnapshot>> {
        let key = KvGroupMembersKey { store_id, group_id }.to_path();
        let GetOutcome::Found { value, revision } = self
            .kv
            .get(0, 0, key.as_bytes(), ReadMode::Linearizable, None)
            .await?
        else {
            return Ok(None);
        };
        let record: GroupMembership =
            serde_json::from_slice(&value).map_err(|error| Error::SysdataDecode {
                key: key.clone(),
                reason: error.to_string(),
            })?;
        record.validate().map_err(|reason| Error::SysdataDecode {
            key: key.clone(),
            reason,
        })?;
        if record.store_id != store_id || record.group_id != group_id {
            return Err(Error::SysdataDecode {
                key,
                reason: "membership identity differs from key".into(),
            });
        }
        Ok(Some(GroupMembershipSnapshot { record, revision }))
    }

    /// Every membership record, for a coordinator that looks for changes
    /// that were left recorded as begun.
    ///
    /// # Errors
    /// Returns transport and decoding errors.
    pub async fn list(&self) -> Result<Vec<GroupMembership>> {
        let prefix = KvGroupMembersKey::prefix_all();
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
                records.push(
                    serde_json::from_slice(value).map_err(|error| Error::SysdataDecode {
                        key: String::from_utf8_lossy(key).into_owned(),
                        reason: error.to_string(),
                    })?,
                );
            }
            match items.last() {
                Some((last, _)) if truncated => start_after = last.to_vec(),
                _ => return Ok(records),
            }
        }
    }

    /// Create fresh membership at the first epoch in Installing state.
    ///
    /// # Errors
    /// Existing authority returns conflict. Unknown CAS outcomes stay unknown;
    /// callers reconcile by reading the exact epoch and complete members.
    pub async fn create(
        &self,
        store_id: u64,
        group_id: u64,
        members: Vec<GroupMember>,
    ) -> Result<GroupMembershipSnapshot> {
        let key = KvGroupMembersKey { store_id, group_id }.to_path();
        let members = canonical_members(members).map_err(|reason| Error::SysdataDecode { key, reason })?;
        self.publish(
            GroupMembership {
                store_id,
                group_id,
                epoch: FIRST_MEMBERSHIP_EPOCH,
                members,
                installation: GroupMembershipState::Installing {
                    previous_members: Vec::new(),
                },
                boundary_slot: None,
            },
            0,
            0,
        )
        .await
    }

    /// Submit a complete successor only while the expected epoch is Ready.
    ///
    /// # Errors
    /// Stale epochs, absent authority or an Installing record return conflict.
    /// No conflict is retried using a newer epoch.
    pub async fn begin_change(
        &self,
        store_id: u64,
        group_id: u64,
        expected_epoch: u64,
        members: Vec<GroupMember>,
    ) -> Result<GroupMembershipSnapshot> {
        let current = self
            .read(store_id, group_id)
            .await?
            .ok_or_else(|| conflict(store_id, group_id, expected_epoch))?;
        if current.record.epoch != expected_epoch
            || current.record.installation != GroupMembershipState::Ready
        {
            return Err(conflict(store_id, group_id, expected_epoch));
        }
        let epoch = expected_epoch
            .checked_add(1)
            .ok_or_else(|| Error::Server("membership epoch exhausted".into()))?;
        let members = canonical_members(members)
            .and_then(|members| {
                validate_single_voter_change(&current.record.members, &members).map(|()| members)
            })
            .map_err(|reason| Error::SysdataDecode {
                key: KvGroupMembersKey { store_id, group_id }.to_path(),
                reason,
            })?;
        self.publish(
            GroupMembership {
                store_id,
                group_id,
                epoch,
                members,
                installation: GroupMembershipState::Installing {
                    previous_members: current.record.members,
                },
                // Installed with the boundary the change before fixed.
                boundary_slot: current.record.boundary_slot,
            },
            current.revision,
            expected_epoch,
        )
        .await
    }

    /// Record completion after the coordinator verifies installation/fencing.
    ///
    /// # Errors
    /// A changed authoritative record returns conflict. An unknown write is
    /// confirmed by rereading the exact Ready epoch, never by clearing blindly.
    pub async fn complete(
        &self,
        installed: &GroupMembershipSnapshot,
        boundary_slot: Option<u64>,
    ) -> Result<GroupMembershipSnapshot> {
        let mut record = installed.record.clone();
        if record.installation == GroupMembershipState::Ready {
            return Err(conflict(record.store_id, record.group_id, record.epoch));
        }
        record.installation = GroupMembershipState::Ready;
        record.boundary_slot = boundary_slot;
        let epoch = record.epoch;
        match self.publish(record.clone(), installed.revision, epoch).await {
            Ok(completed) => Ok(completed),
            Err(error @ (Error::MembershipConflict { .. } | Error::OutcomeUnknown)) => {
                if let Ok(Some(current)) = self.read(record.store_id, record.group_id).await {
                    if current.record == record {
                        return Ok(current);
                    }
                }
                Err(error)
            }
            Err(error) => Err(error),
        }
    }

    /// Write the record again as it is. The record gets a new revision, so
    /// a conditional write of a party that read it before loses: one that
    /// takes a membership operation over shuts out the change its
    /// predecessor may still have on the way.
    ///
    /// # Errors
    /// Returns transport and decoding errors, and a conflict when the
    /// record keeps changing.
    pub async fn fence(&self, store_id: u64, group_id: u64) -> Result<Option<GroupMembershipSnapshot>> {
        let mut last = None;
        for _ in 0..ALLOCATION_ATTEMPTS {
            let Some(current) = self.read(store_id, group_id).await? else {
                return Ok(None);
            };
            let epoch = current.record.epoch;
            match self.publish(current.record, current.revision, epoch).await {
                Ok(written) => return Ok(Some(written)),
                Err(error @ (Error::MembershipConflict { .. } | Error::OutcomeUnknown)) => {
                    last = Some(error);
                }
                Err(error) => return Err(error),
            }
        }
        Err(last.unwrap_or_else(|| conflict(store_id, group_id, 0)))
    }

    /// Take a replica id for a replica that joins the group. Group 0 gives
    /// every id of a group out once: two additions made at once get two
    /// ids, and no caller chooses one.
    ///
    /// The id is the next free one and at least `floor`, which the caller
    /// derives from the ids the group already uses: the first members of a
    /// group did not take theirs here. An id taken by an addition that does
    /// not complete is not given out again.
    ///
    /// # Errors
    /// Returns transport and decoding errors, and the last write error when
    /// the conditional write keeps losing.
    pub async fn allocate_replica_id(&self, store_id: u64, group_id: u64, floor: u64) -> Result<u64> {
        let key = KvNextReplicaKey { store_id, group_id }.to_path();
        let mut last = None;
        for _ in 0..ALLOCATION_ATTEMPTS {
            let (id, revision) = match self
                .kv
                .get(0, 0, key.as_bytes(), ReadMode::Linearizable, None)
                .await?
            {
                GetOutcome::Found { value, revision } => {
                    let next: u64 = serde_json::from_slice(&value).map_err(|error| Error::SysdataDecode {
                        key: key.clone(),
                        reason: error.to_string(),
                    })?;
                    (next.max(floor), revision)
                }
                GetOutcome::NotFound => (floor, 0),
            };
            let after = id
                .checked_add(1)
                .ok_or_else(|| Error::Server("replica id space is exhausted".into()))?;
            let payload = serde_json::to_vec(&after).map_err(|error| Error::SysdataDecode {
                key: key.clone(),
                reason: error.to_string(),
            })?;
            match self.kv.put_cas(0, 0, key.as_bytes(), &payload, revision).await {
                Ok(_) => return Ok(id),
                // Another allocation moved the record, or this write may
                // have: read again. An id is returned only for a write that
                // is known to be applied.
                Err(error @ (Error::CasFailed { .. } | Error::CasBusy | Error::OutcomeUnknown)) => {
                    last = Some(error);
                }
                Err(error) => return Err(error),
            }
        }
        Err(last.unwrap_or_else(|| Error::Server("replica id allocation did not run".into())))
    }

    /// Retire the id of a replica that leaves the group: no replica that
    /// joins later is given it. The next free id is raised above it; the
    /// first members of a group did not take their ids here, so the record
    /// may not cover them yet.
    ///
    /// # Errors
    /// Returns transport and decoding errors, and the last write error when
    /// the conditional write keeps losing.
    pub async fn retire_replica_id(&self, store_id: u64, group_id: u64, replica_id: u64) -> Result<()> {
        let floor = replica_id
            .checked_add(1)
            .ok_or_else(|| Error::Server("replica id space is exhausted".into()))?;
        let key = KvNextReplicaKey { store_id, group_id }.to_path();
        let payload = serde_json::to_vec(&floor).map_err(|error| Error::SysdataDecode {
            key: key.clone(),
            reason: error.to_string(),
        })?;
        let mut last = None;
        for _ in 0..ALLOCATION_ATTEMPTS {
            let revision = match self
                .kv
                .get(0, 0, key.as_bytes(), ReadMode::Linearizable, None)
                .await?
            {
                GetOutcome::Found { value, revision } => {
                    let next: u64 = serde_json::from_slice(&value).map_err(|error| Error::SysdataDecode {
                        key: key.clone(),
                        reason: error.to_string(),
                    })?;
                    if next >= floor {
                        return Ok(());
                    }
                    revision
                }
                GetOutcome::NotFound => 0,
            };
            match self.kv.put_cas(0, 0, key.as_bytes(), &payload, revision).await {
                Ok(_) => return Ok(()),
                Err(error @ (Error::CasFailed { .. } | Error::CasBusy | Error::OutcomeUnknown)) => {
                    last = Some(error);
                }
                Err(error) => return Err(error),
            }
        }
        Err(last.unwrap_or_else(|| Error::Server("replica id retirement did not run".into())))
    }

    /// Remove the authoritative record after the group has been removed from
    /// every hosting node. A lost delete response is confirmed by a
    /// linearizable read and never treated as success blindly.
    ///
    /// # Errors
    /// Returns transport, delete, or confirmation errors.
    pub async fn remove(&self, store_id: u64, group_id: u64) -> Result<()> {
        // The ids of a group go with it. A delete whose outcome is unknown
        // is repeated by the retry of this removal.
        let next = KvNextReplicaKey { store_id, group_id }.to_path();
        self.kv.delete(0, 0, next.as_bytes(), None).await?;
        let key = KvGroupMembersKey { store_id, group_id }.to_path();
        match self.kv.delete(0, 0, key.as_bytes(), None).await {
            Ok(_) => Ok(()),
            Err(error @ (Error::OutcomeUnknown | Error::CasFailed { .. })) => {
                match self.read(store_id, group_id).await? {
                    None => Ok(()),
                    Some(_) => Err(error),
                }
            }
            Err(error) => Err(error),
        }
    }

    async fn publish(
        &self,
        record: GroupMembership,
        expected_revision: u64,
        expected_epoch: u64,
    ) -> Result<GroupMembershipSnapshot> {
        let key = KvGroupMembersKey {
            store_id: record.store_id,
            group_id: record.group_id,
        }
        .to_path();
        record.validate().map_err(|reason| Error::SysdataDecode {
            key: key.clone(),
            reason,
        })?;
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
                    conflict(record.store_id, record.group_id, expected_epoch)
                }
                other => other,
            })?;
        Ok(GroupMembershipSnapshot {
            record,
            revision: outcome.revision,
        })
    }
}

fn conflict(store_id: u64, group_id: u64, expected_epoch: u64) -> Error {
    Error::MembershipConflict {
        store_id,
        group_id,
        expected_epoch,
    }
}
