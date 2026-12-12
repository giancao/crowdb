// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The resolve RPCs: a replica reports which proposals its journal holds and
//! hands out entries by identity. Both are read-only on the replica.

use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use crowdb_paxos_kv::cluster::group::PxGroup;
use crowdb_paxos_kv::cluster::{
    PaxosKvServer, PxKvStore, PxLocalReplica, PxLocalReplicaRole, PxRemoteReplica,
};
use crowdb_paxos_kv::common::config::WalConfig;
use crowdb_paxos_kv::paxos::resolve::{PxResolveAnswer, PxSlotAnswer, MAX_RESOLVE_QUERY_SLOTS};
use crowdb_paxos_kv::paxos::roles::{PxAcceptReply, PxBallot, PxLogEntry};
use crowdb_paxos_kv::rpc::PxRpcTransport;
use crowdb_paxos_kv::wal::{IoBackend, MemBlockDevice, WalEngine};

use crate::test_util::encode_put_payload;

const GROUP: u64 = 1;

fn entry(slot: u64, term: u64, value: &[u8]) -> PxLogEntry {
    PxLogEntry {
        slot,
        ballot: PxBallot::new(0, 1),
        term,
        payload: Bytes::from(encode_put_payload(b"key", value)).into(),
    }
}

struct Responder {
    store: Arc<PxKvStore>,
    journal: MemBlockDevice,
    remote: PxRemoteReplica,
}

impl Responder {
    /// Replica 2 with a journal, reachable over the RPC transport.
    async fn start() -> Self {
        let journal = MemBlockDevice::new();
        let config = WalConfig {
            wal_disks: vec![PathBuf::from("/journal")],
            ..WalConfig::default()
        };
        let wal = WalEngine::create(Arc::new(IoBackend::MemBlock(journal.clone())), config, GROUP)
            .await
            .unwrap();
        let mut replica = PxLocalReplica::new(2, PxLocalReplicaRole::Follower);
        replica.set_wal(wal);
        let store = Arc::new(PxKvStore::new(2, "127.0.0.1:0".parse().unwrap()));
        store.add_group_without_election(PxGroup::new(GROUP, replica));
        store.start().await.unwrap();
        let remote = PxRemoteReplica::new(2, store.listen_addr().unwrap().to_string());
        remote.set_rpc_transport(Arc::new(PxRpcTransport::with_peer_discovery_for_tests()));
        Self {
            store,
            journal,
            remote,
        }
    }

    fn group(&self) -> Arc<PxGroup> {
        self.store.get_group(GROUP).unwrap()
    }

    async fn stop(self) {
        self.store.stop();
        self.store.join().await;
    }
}

/// Slots 1 to 3 are accepted and in the journal, slot 1 is applied, slot 4
/// is accepted in memory only and slot 5 holds nothing.
#[tokio::test]
async fn a_query_reports_what_the_journal_holds_and_changes_nothing() {
    let _network = crate::common::net_lock::lock().await;
    let responder = Responder::start().await;
    let group = responder.group();
    let replica = group.local_replica();
    for slot in 1..=3 {
        assert!(matches!(
            replica.on_accept(&entry(slot, 1, b"v")).await,
            PxAcceptReply::Accepted { .. }
        ));
    }
    replica.learn_chosen(&entry(1, 1, b"v"), &[]).await;
    assert!(matches!(
        replica.on_accept_inner(&entry(4, 1, b"memory")).await,
        PxAcceptReply::Accepted { .. }
    ));
    let writes = responder.journal.write_count();
    let promised = replica.promised_at(3).await;

    let PxResolveAnswer::Reply(reply) = responder
        .remote
        .send_resolve_query(GROUP, group.membership_epoch(), 1, 5)
        .await
        .unwrap()
    else {
        panic!("the epochs are equal");
    };
    assert_eq!(reply.contiguous_applied, 1);
    assert_eq!(reply.trim_slot, 0);
    assert_eq!(reply.highest_accepted_slot, 4);
    let held = entry(2, 1, b"v").number();
    assert_eq!(reply.slot_reply(2, true).answer, PxSlotAnswer::Accepted(held));
    assert!(reply.slot_reply(1, true).applied);
    assert!(!reply.slot_reply(2, true).applied);
    assert_eq!(
        reply.slot_reply(4, true).answer,
        PxSlotAnswer::Pending,
        "an accept outside the journal was reported as held"
    );
    assert_eq!(reply.slot_reply(5, true).answer, PxSlotAnswer::Nothing);

    assert_eq!(
        responder.journal.write_count(),
        writes,
        "the query wrote the journal"
    );
    assert_eq!(replica.promised_at(3).await, promised);
    assert_eq!(replica.promised_at(5).await, None, "the query opened a slot");
    responder.stop().await;
}

#[tokio::test]
async fn a_query_of_another_membership_epoch_or_an_oversized_range_is_not_answered() {
    let _network = crate::common::net_lock::lock().await;
    let responder = Responder::start().await;
    let group = responder.group();
    let epoch = group.membership_epoch();

    let answer = responder
        .remote
        .send_resolve_query(GROUP, epoch + 1, 1, 5)
        .await
        .unwrap();
    assert_eq!(
        answer,
        PxResolveAnswer::EpochMismatch {
            responder_epoch: epoch
        }
    );
    assert_eq!(
        group.membership_epoch(),
        epoch,
        "a query changed the responder's epoch"
    );

    assert!(responder
        .remote
        .send_resolve_query(GROUP, epoch, 1, MAX_RESOLVE_QUERY_SLOTS + 1)
        .await
        .is_err());
    responder.stop().await;
}

/// A fetch returns an entry only for the proposal number it is asked for.
#[tokio::test]
async fn a_fetch_returns_the_entries_held_with_the_asked_number() {
    let _network = crate::common::net_lock::lock().await;
    let responder = Responder::start().await;
    let group = responder.group();
    let replica = group.local_replica();
    for slot in 1..=2 {
        assert!(matches!(
            replica.on_accept(&entry(slot, 1, b"held")).await,
            PxAcceptReply::Accepted { .. }
        ));
    }
    let wanted = [
        (1, entry(1, 1, b"held").number()),
        // Slot 2 holds the proposal of another term than the one asked for.
        (2, entry(2, 2, b"held").number()),
        (3, entry(3, 1, b"held").number()),
    ];
    let writes = responder.journal.write_count();
    let PxResolveAnswer::Reply(entries) = responder
        .remote
        .send_resolve_fetch(GROUP, group.membership_epoch(), &wanted)
        .await
        .unwrap()
    else {
        panic!("the epochs are equal");
    };
    assert_eq!(entries, vec![entry(1, 1, b"held")]);
    assert_eq!(responder.journal.write_count(), writes);
    responder.stop().await;
}

/// A resolve round does not ask how much journal a member holds. A replica
/// that decides whether to start from the Tree it has does: it is told the
/// member's membership epoch and the bytes of journal from the slot after
/// its Tree's coverage on, or that the member no longer holds that history.
#[tokio::test]
async fn the_journal_a_member_holds_is_reported_to_the_replica_that_asks_for_it() {
    use crowdb_paxos_kv::paxos::roles::Acceptor;
    let _network = crate::common::net_lock::lock().await;
    let responder = Responder::start().await;
    let group = responder.group();
    let replica = group.local_replica();
    for slot in 1..=3 {
        assert!(matches!(
            replica.on_accept(&entry(slot, 1, b"v")).await,
            PxAcceptReply::Accepted { .. }
        ));
    }
    let held_from_two = replica.journal_bytes_from(2).await.unwrap();
    assert!(held_from_two > 0);

    let PxResolveAnswer::Reply(reply) = responder
        .remote
        .send_resolve_query(GROUP, group.membership_epoch(), 2, 2)
        .await
        .unwrap()
    else {
        panic!("the epochs are equal");
    };
    assert_eq!(
        reply.journal_bytes, 0,
        "a resolve round was told the journal size"
    );

    let endpoint = responder.store.listen_addr().unwrap().to_string();
    let asking = PxGroup::new(GROUP, PxLocalReplica::new(3, PxLocalReplicaRole::Follower));
    let held = asking
        .history_after_is_held(&endpoint, 1, None)
        .await
        .unwrap()
        .expect("the member holds what follows slot 1");
    assert_eq!(held.membership_epoch, group.membership_epoch());
    assert_eq!(held.journal_bytes, held_from_two);

    // The member has applied what follows: that does not keep the replica
    // from starting at slot 1.
    for slot in 1..=3 {
        replica.learn_chosen(&entry(slot, 1, b"v"), &[]).await;
    }
    assert_eq!(replica.contiguous_applied(), 3);
    assert!(asking
        .history_after_is_held(&endpoint, 1, None)
        .await
        .unwrap()
        .is_some());

    // Once the member no longer answers for slot 2, it does.
    replica.acceptor.trim(10);
    assert_eq!(
        asking.history_after_is_held(&endpoint, 1, None).await.unwrap(),
        None
    );
    responder.stop().await;
}
