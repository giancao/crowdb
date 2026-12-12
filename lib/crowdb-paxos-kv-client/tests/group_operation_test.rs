// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The membership operation of a group is one record in Group 0. Every
//! write of it is conditional: a group has one operation in progress, and a
//! party whose write lost knows that another holds the record.

use std::sync::Arc;

use crowdb_paxos_kv::cluster::{
    group::PxGroup, paxos_kv_server::PaxosKvServer, PxKvStore, PxLocalReplica, PxLocalReplicaRole,
};
use crowdb_paxos_kv_client::{
    ClientConfig, Error, GroupMembershipClient, GroupOperationClient, PaxosKvClient,
};
use crowdb_protocol::kv_membership::{ChangeStep, GroupMember, GroupOperationKind, GroupOperationState};

/// Group 0 on one store, with the clients of its records.
struct Fixture {
    store: Arc<PxKvStore>,
    operations: GroupOperationClient,
    membership: GroupMembershipClient,
}

impl Fixture {
    async fn start() -> Self {
        let store = Arc::new(PxKvStore::new(0, "127.0.0.1:0".parse().unwrap()));
        store.add_group(PxGroup::new(
            0,
            PxLocalReplica::new(1, PxLocalReplicaRole::Leader),
        ));
        store.start().await.unwrap();
        let client = PaxosKvClient::new(ClientConfig::new(vec![]));
        client.seed_leader(0, 0, store.listen_addr().unwrap().to_string());
        let client = Arc::new(client);
        let metadata = crowdb_paxos_kv_client::CrowdbSysmdClient::from_shared(Arc::clone(&client));
        for group in [2, 3] {
            metadata.add_group(1, group).await.unwrap();
        }
        Self {
            store,
            operations: GroupOperationClient::from_shared(Arc::clone(&client)),
            membership: GroupMembershipClient::from_shared(client),
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.store.stop();
    }
}

const ADD: GroupOperationKind = GroupOperationKind::AddReplica { node_id: 7 };

fn refused(outcome: &Result<impl std::fmt::Debug, Error>) -> bool {
    matches!(outcome, Err(Error::OperationConflict { .. }))
}

#[tokio::test]
async fn of_two_submissions_at_once_one_is_recorded() {
    let fixture = Fixture::start().await;
    let remove = GroupOperationKind::RemoveReplica {
        replica_id: 3,
        unreachable: false,
    };
    let (first, second) = tokio::join!(
        fixture.operations.submit(1, 2, ADD),
        fixture.operations.submit(1, 2, remove)
    );
    assert_ne!(first.is_ok(), second.is_ok(), "{first:?}, {second:?}");
    assert!(refused(&first) || refused(&second), "{first:?}, {second:?}");
    let recorded = fixture.operations.read(1, 2).await.unwrap().unwrap();
    let submitted = first.or(second).unwrap();
    assert_eq!(recorded.record(), submitted.record());
    assert_eq!(recorded.record().state, GroupOperationState::Submitted);
    // Another group takes its own operation meanwhile.
    fixture.operations.submit(1, 3, ADD).await.unwrap();
    assert_eq!(fixture.operations.list().await.unwrap().len(), 2);
}

#[tokio::test]
async fn a_group_takes_the_next_operation_when_the_last_has_ended() {
    let fixture = Fixture::start().await;
    let first = fixture.operations.submit(1, 2, ADD).await.unwrap();
    assert_eq!((first.record().id, first.record().replica_id), (1, None));
    assert_eq!((first.record().node_id, first.record().executor), (Some(7), 0));
    assert!(refused(&fixture.operations.submit(1, 2, ADD).await));

    let mut ended = first.record().clone();
    ended.state = GroupOperationState::Failed;
    ended.error = Some("the replica made no progress".into());
    fixture.operations.update(&first, ended).await.unwrap();

    let remove = GroupOperationKind::RemoveReplica {
        replica_id: 3,
        unreachable: false,
    };
    let next = fixture.operations.submit(1, 2, remove).await.unwrap();
    assert_eq!((next.record().id, next.record().replica_id), (2, Some(3)));
    assert_eq!(next.record().error, None);
}

#[tokio::test]
async fn an_update_over_a_record_that_changed_is_refused() {
    let fixture = Fixture::start().await;
    let submitted = fixture.operations.submit(1, 2, ADD).await.unwrap();
    let mut running = submitted.record().clone();
    running.state = GroupOperationState::Running;
    running.step = Some(ChangeStep::Joining);
    let held = fixture
        .operations
        .update(&submitted, running.clone())
        .await
        .unwrap();

    // A party that still holds what it read before loses its write.
    let mut stale = submitted.record().clone();
    stale.state = GroupOperationState::Failed;
    assert!(refused(&fixture.operations.update(&submitted, stale).await));
    let recorded = fixture.operations.read(1, 2).await.unwrap().unwrap();
    assert_eq!(recorded.record(), held.record());

    // An update keeps the identity of the record it is written over.
    let mut other = running;
    other.id += 1;
    assert!(refused(&fixture.operations.update(&held, other).await));
}

#[tokio::test]
async fn an_operation_is_cancelled_until_its_change_is_recorded() {
    let fixture = Fixture::start().await;
    assert!(refused(&fixture.operations.cancel(1, 2).await));
    let members = vec![GroupMember {
        replica_id: 1,
        node_id: 2,
        endpoint: "127.0.0.1:1".into(),
        voting: true,
    }];
    let installing = fixture.membership.create(1, 2, members).await.unwrap();
    fixture.operations.submit(1, 2, ADD).await.unwrap();
    assert!(
        refused(&fixture.operations.cancel(1, 2).await),
        "a recorded change only goes forward"
    );

    fixture.membership.complete(&installing, None).await.unwrap();
    let cancelled = fixture.operations.cancel(1, 2).await.unwrap();
    assert!(cancelled.record().cancel_requested);
    assert_eq!(cancelled.record().state, GroupOperationState::Submitted);
}

#[tokio::test]
async fn only_a_stopped_operation_is_tried_again() {
    let fixture = Fixture::start().await;
    let submitted = fixture.operations.submit(1, 2, ADD).await.unwrap();
    assert!(refused(&fixture.operations.retry(1, 2).await));

    let mut stopped = submitted.record().clone();
    stopped.state = GroupOperationState::Stopped;
    stopped.error = Some("node 7 refused the install".into());
    fixture.operations.update(&submitted, stopped).await.unwrap();
    assert!(
        refused(&fixture.operations.cancel(1, 2).await),
        "a stopped operation has a recorded change"
    );

    let again = fixture.operations.retry(1, 2).await.unwrap();
    assert_eq!(again.record().state, GroupOperationState::Submitted);
    assert_eq!((again.record().id, again.record().error.as_ref()), (1, None));
}

#[tokio::test]
async fn group_zero_takes_no_recorded_operation() {
    let fixture = Fixture::start().await;
    assert!(refused(&fixture.operations.submit(0, 0, ADD).await));
    assert!(fixture.operations.read(0, 0).await.unwrap().is_none());
}

/// A party that read the membership record and writes on that reading
/// loses once the record was fenced: the record is the same, its revision
/// is not.
#[tokio::test]
async fn a_fenced_membership_record_refuses_a_change_begun_on_an_earlier_reading() {
    let fixture = Fixture::start().await;
    assert!(fixture.membership.fence(1, 2).await.unwrap().is_none());
    let members = vec![GroupMember {
        replica_id: 1,
        node_id: 2,
        endpoint: "127.0.0.1:1".into(),
        voting: true,
    }];
    let installing = fixture.membership.create(1, 2, members).await.unwrap();
    let fenced = fixture.membership.fence(1, 2).await.unwrap().unwrap();
    assert_eq!(fenced.record(), installing.record());

    // The completion on the earlier reading loses; on the fenced one it holds.
    let lost = fixture.membership.complete(&installing, None).await;
    assert!(matches!(lost, Err(Error::MembershipConflict { .. })), "{lost:?}");
    fixture.membership.complete(&fenced, None).await.unwrap();
}

/// Fresh groups have no operation key. A delete and an Add from independent
/// callers must still compete on the first write. A deleted group cannot
/// acquire a new operation until it is created again.
#[tokio::test]
async fn the_first_membership_submission_and_deletion_have_one_winner() {
    let fixture = Fixture::start().await;
    let ops = &fixture.operations;
    let (added, deleted) = tokio::join!(ops.submit(1, 2, ADD), ops.begin_deletion(1, 2, None));
    assert_ne!(added.is_ok(), deleted.is_ok());
    if let Ok(deletion) = deleted {
        assert!(refused(&added));
        assert!(refused(&ops.supersede(1, 2, ADD).await));
        ops.finish_deletion(&deletion).await.unwrap();
        assert!(refused(&ops.submit(1, 2, ADD).await));
    } else {
        assert_eq!(
            ops.read(1, 2).await.unwrap().unwrap().record(),
            added.unwrap().record()
        );
    }
}

#[tokio::test]
async fn stored_operations_require_the_submission_identity_and_the_set_of_unconfirmed_replicas() {
    let fixture = Fixture::start().await;
    let kv = PaxosKvClient::new(ClientConfig::new(vec![]));
    kv.seed_leader(0, 0, fixture.store.listen_addr().unwrap().to_string());
    let key = b"/kv/operation/1/2";
    fixture.operations.submit(1, 2, ADD).await.unwrap();
    let crowdb_paxos_kv_client::GetOutcome::Found { value, .. } = kv
        .get(0, 0, key, crowdb_paxos_kv_client::ReadMode::Linearizable, None)
        .await
        .unwrap()
    else {
        panic!("submitted operation missing")
    };
    let saved: serde_json::Value = serde_json::from_slice(&value).unwrap();
    for field in ["submission_id", "unconfirmed_replicas"] {
        let mut old = saved.clone();
        assert!(old.as_object_mut().unwrap().remove(field).is_some());
        kv.put(0, 0, key, &serde_json::to_vec(&old).unwrap(), None)
            .await
            .unwrap();
        assert!(matches!(
            fixture.operations.read(1, 2).await,
            Err(Error::SysdataDecode { .. })
        ));
    }
}
