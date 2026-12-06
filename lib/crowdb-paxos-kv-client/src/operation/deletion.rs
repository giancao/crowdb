// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Membership submissions and group deletion compete for the same Group 0 record.

use std::collections::BTreeSet;

use bytes::Bytes;
use crowdb_protocol::key::{
    KvGroupKey, KvGroupMembersKey, KvGroupOperationKey, KvNextReplicaKey, KvReplicaKey, TextKey,
};
use crowdb_protocol::kv_membership::GroupOperation;
use serde::{Deserialize, Serialize};

use super::{conflict, decode, GroupOperationClient, GroupOperationSnapshot};
use crate::{BatchOp, Error, GetOutcome, ReadMode, Result};

/// (node id, replica id). A node may have hosted several attempts for one group.
pub(super) type Locations = BTreeSet<(u64, u64)>;

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
pub(super) enum Record {
    Removing {
        deleting_replicas: Locations,
        confirmed: Locations,
    },
    Membership {
        #[serde(flatten)]
        operation: GroupOperation,
        #[serde(default)]
        unconfirmed_replicas: Option<Locations>,
    },
}

/// When no operation exists yet, fence the first write with the revision of
/// the group itself. A delayed create-if-absent could otherwise resurrect an
/// operation after a complete deletion (both keys would be absent again).
pub(super) struct Admission {
    key: String,
    value: Bytes,
    revision: u64,
}

/// The durable identities to confirm before retiring the group in Group 0.
pub struct GroupDeletion {
    store_id: u64,
    group_id: u64,
    revision: u64,
    replicas: Locations,
    confirmed: Locations,
}

impl GroupDeletion {
    /// Revision of the deletion claim authorizing the next node request.
    #[must_use]
    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// Identities that still need a node acknowledgment.
    pub fn remaining(&self) -> impl Iterator<Item = (u64, u64)> + '_ {
        self.replicas.difference(&self.confirmed).copied()
    }

    /// Exact identities to remove, including allocations that never became voters.
    pub fn replicas(&self) -> impl Iterator<Item = (u64, u64)> + '_ {
        self.replicas.iter().copied()
    }
}

impl GroupOperationClient {
    pub(super) async fn admission(&self, store_id: u64, group_id: u64) -> Result<Admission> {
        let key = KvGroupKey { store_id, group_id }.to_path();
        if let GetOutcome::Found { value, revision } = self
            .kv
            .get(0, 0, key.as_bytes(), ReadMode::Linearizable, None)
            .await?
        {
            return Ok(Admission { key, value, revision });
        }
        // A membership-only group must use the same first-operation fence as
        // a projected group. Materialize the projection under its membership
        // revision before handing out that fence.
        let members = KvGroupMembersKey { store_id, group_id }.to_path();
        if let GetOutcome::Found { value, revision } = self
            .kv
            .get(0, 0, members.as_bytes(), ReadMode::Linearizable, None)
            .await?
        {
            let group = crowdb_protocol::common::GroupValue { store_id, group_id };
            let bytes = Bytes::from(serde_json::to_vec(&group).map_err(|error| Error::SysdataDecode {
                key: key.clone(),
                reason: error.to_string(),
            })?);
            let ops = [
                BatchOp::Put {
                    key: Bytes::copy_from_slice(members.as_bytes()),
                    value,
                },
                BatchOp::Put {
                    key: Bytes::copy_from_slice(key.as_bytes()),
                    value: bytes.clone(),
                },
            ];
            let written = self
                .kv
                .batch_write_cas(0, 0, &ops, members.as_bytes(), revision)
                .await?;
            return Ok(Admission {
                key,
                value: bytes,
                revision: written.revision,
            });
        }
        Err(conflict(store_id, group_id, "group does not exist"))
    }

    pub(super) async fn stored(&self, store_id: u64, group_id: u64) -> Result<Option<(Record, u64)>> {
        let key = KvGroupOperationKey { store_id, group_id }.to_path();
        match self
            .kv
            .get(0, 0, key.as_bytes(), ReadMode::Linearizable, None)
            .await?
        {
            GetOutcome::Found { value, revision } => Ok(Some((decode(&key, &value)?, revision))),
            GetOutcome::NotFound => Ok(None),
        }
    }

    pub(super) async fn write_record(
        &self,
        store_id: u64,
        group_id: u64,
        row: &Record,
        revision: u64,
        first: Option<&Admission>,
    ) -> Result<u64> {
        let key = KvGroupOperationKey { store_id, group_id }.to_path();
        let payload = serde_json::to_vec(row).map_err(|error| Error::SysdataDecode {
            key: key.clone(),
            reason: error.to_string(),
        })?;
        let written = if let Some(group) = first {
            let ops = [
                BatchOp::Put {
                    key: Bytes::copy_from_slice(group.key.as_bytes()),
                    value: group.value.clone(),
                },
                BatchOp::Put {
                    key: Bytes::from(key),
                    value: payload.into(),
                },
            ];
            self.kv
                .batch_write_cas(0, 0, &ops, group.key.as_bytes(), group.revision)
                .await
        } else {
            self.kv.put_cas(0, 0, key.as_bytes(), &payload, revision).await
        };
        written
            .map(|outcome| outcome.revision)
            .map_err(|error| match error {
                Error::CasFailed { .. } | Error::CasBusy => {
                    conflict(store_id, group_id, "the group or its operation changed meanwhile")
                }
                other => other,
            })
    }

    /// Reserve deletion, or resume the exact set previously recorded for it.
    ///
    /// # Errors
    /// Rejects an active operation, an interrupted install, and competing submissions.
    pub async fn begin_deletion(
        &self,
        store_id: u64,
        group_id: u64,
        last_replica: Option<u64>,
    ) -> crate::mgmt::Result<GroupDeletion> {
        if (store_id, group_id) == (0, 0) {
            return Err(super::group_zero().into());
        }
        let group = self.admission(store_id, group_id).await?;
        let previous = self.stored(store_id, group_id).await?;
        let (mut replicas, before) = match previous {
            Some((
                Record::Removing {
                    deleting_replicas,
                    confirmed,
                },
                revision,
            )) => {
                return Ok(GroupDeletion {
                    store_id,
                    group_id,
                    revision,
                    replicas: deleting_replicas,
                    confirmed,
                })
            }
            Some((
                Record::Membership {
                    operation,
                    unconfirmed_replicas,
                },
                revision,
            )) => {
                if operation.state.in_progress() {
                    return Err(conflict(store_id, group_id, "a membership operation is in progress").into());
                }
                (placements(&operation, unconfirmed_replicas), Some(revision))
            }
            None => (Locations::new(), None),
        };
        if self.installing(store_id, group_id).await? {
            return Err(conflict(store_id, group_id, "a membership change is installing").into());
        }
        let sysmd = crate::PaxosKvClusterMetaClient::from_shared(self.kv.clone());
        let members = sysmd.list_replicas_in_group(store_id, group_id).await?;
        if let Some(last) = last_replica {
            if !matches!(members.as_slice(),[member] if member.replica_id==last) {
                return Err(conflict(store_id, group_id, "the replica is no longer the last member").into());
            }
        }
        let projection = sysmd.list_replica_records_in_group(store_id, group_id).await?;
        replicas.extend(
            members
                .into_iter()
                .chain(projection)
                .map(|r| (r.node_id, r.replica_id)),
        );
        let row = Record::Removing {
            deleting_replicas: replicas.clone(),
            confirmed: Locations::new(),
        };
        let revision = self
            .write_record(
                store_id,
                group_id,
                &row,
                before.unwrap_or(0),
                before.is_none().then_some(&group),
            )
            .await?;
        Ok(GroupDeletion {
            store_id,
            group_id,
            revision,
            replicas,
            confirmed: Locations::new(),
        })
    }

    /// Check a node request under its local membership guard before deleting a replica.
    ///
    /// # Errors
    /// A superseded claim or unavailable authority prevents local mutation.
    pub async fn verify_deletion(
        &self,
        store_id: u64,
        group_id: u64,
        replica_id: u64,
        revision: u64,
    ) -> Result<()> {
        if matches!(self.stored(store_id, group_id).await?, Some((Record::Removing { deleting_replicas, .. }, current))
            if current == revision && deleting_replicas.iter().any(|(_, id)| *id == replica_id))
        {
            Ok(())
        } else {
            Err(conflict(
                store_id,
                group_id,
                "the group deletion no longer owns this replica",
            ))
        }
    }

    /// Remember node acknowledgments so a retry only contacts outstanding replicas.
    ///
    /// # Errors
    /// A competing writer or an unknown write outcome requires rereading the claim.
    pub async fn confirm_removals(
        &self,
        deletion: &mut GroupDeletion,
        removed: impl IntoIterator<Item = (u64, u64)>,
    ) -> Result<()> {
        let mut confirmed = deletion.confirmed.clone();
        confirmed.extend(
            removed
                .into_iter()
                .filter(|location| deletion.replicas.contains(location)),
        );
        if confirmed == deletion.confirmed {
            return Ok(());
        }
        let row = Record::Removing {
            deleting_replicas: deletion.replicas.clone(),
            confirmed: confirmed.clone(),
        };
        let revision = match self
            .write_record(
                deletion.store_id,
                deletion.group_id,
                &row,
                deletion.revision,
                None,
            )
            .await
        {
            Ok(revision) => revision,
            Err(Error::OutcomeUnknown) => match self.stored(deletion.store_id, deletion.group_id).await? {
                Some((
                    Record::Removing {
                        deleting_replicas,
                        confirmed: actual,
                    },
                    rev,
                )) if deleting_replicas == deletion.replicas && actual == confirmed => rev,
                _ => return Err(Error::OutcomeUnknown),
            },
            Err(error) => return Err(error),
        };
        deletion.revision = revision;
        deletion.confirmed = confirmed;
        Ok(())
    }

    /// Retire all group authority in the same conditional write after the
    /// caller has confirmed removal of the named replicas.
    ///
    /// # Errors
    /// Rejects a stale deletion and propagates uncertain write outcomes.
    pub async fn finish_deletion(&self, deletion: &GroupDeletion) -> Result<()> {
        let (store_id, group_id) = (deletion.store_id, deletion.group_id);
        if deletion.confirmed != deletion.replicas {
            return Err(conflict(store_id, group_id, "waiting for replica cleanup"));
        }
        let key = KvGroupOperationKey { store_id, group_id }.to_path();
        let ops: Vec<_> = [
            key.clone(),
            KvGroupKey { store_id, group_id }.to_path(),
            KvGroupMembersKey { store_id, group_id }.to_path(),
            KvNextReplicaKey { store_id, group_id }.to_path(),
        ]
        .into_iter()
        .chain(deletion.replicas().map(|(_, replica_id)| {
            KvReplicaKey {
                store_id,
                group_id,
                replica_id,
            }
            .to_path()
        }))
        .map(|key| BatchOp::Delete { key: key.into() })
        .collect();
        match self
            .kv
            .batch_write_cas(0, 0, &ops, key.as_bytes(), deletion.revision)
            .await
        {
            Ok(_) => Ok(()),
            Err(Error::OutcomeUnknown) => {
                // Only a completed deletion can release this immutable claim.
                match self.stored(store_id, group_id).await? {
                    Some((Record::Removing { .. }, _)) => Err(Error::OutcomeUnknown),
                    _ => Ok(()),
                }
            }
            Err(error) => Err(error),
        }
    }
}

pub(super) fn placements(operation: &GroupOperation, saved: Option<Locations>) -> Locations {
    saved.unwrap_or_else(|| {
        let mut pending = Locations::new();
        if operation.state != crowdb_protocol::kv_membership::GroupOperationState::Succeeded {
            pending.extend(operation.node_id.zip(operation.replica_id));
        }
        pending
    })
}

pub(super) fn membership(
    store_id: u64,
    group_id: u64,
    stored: (Record, u64),
) -> Result<GroupOperationSnapshot> {
    let (row, revision) = stored;
    match row {
        Record::Removing { .. } => Err(conflict(store_id, group_id, "group deletion is in progress")),
        Record::Membership {
            operation,
            unconfirmed_replicas,
        } if (operation.store_id, operation.group_id) == (store_id, group_id) => Ok(GroupOperationSnapshot {
            unconfirmed: placements(&operation, unconfirmed_replicas),
            record: operation,
            revision,
        }),
        Record::Membership { .. } => Err(Error::SysdataDecode {
            key: KvGroupOperationKey { store_id, group_id }.to_path(),
            reason: "operation identity differs from key".into(),
        }),
    }
}
