// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The membership epoch is the high half of the election term.
//!
//! Terms are ordered because any two elections of one configuration share a
//! voter. Two configurations that are two single-member changes apart need
//! not share one: a leader of the later configuration could be elected in a
//! term below one already used in the earlier, and a leader of the earlier
//! could keep leading in the later. A replica that enters a membership
//! epoch therefore raises its term to the epoch's lowest term and stops
//! leading.
//!
//! Membership changes are installed the way the management API installs
//! them: a new group replaces the old one in the store. Terms, roles and
//! requests are driven by the tests.

use std::sync::Arc;
use std::time::Duration;

use crate::common::cluster::{start_cluster_without_drivers, TestCluster};
use crate::test_util::encode_put_payload;
use crowdb_paxos_kv::cluster::group::{DecideThrough, ProposeResult, PxGroup};
use crowdb_paxos_kv::cluster::group_config::{PxGroupConfig, PxGroupMember};
use crowdb_paxos_kv::cluster::group_election::LeaderElection;
use crowdb_paxos_kv::cluster::local_replica::{PxLocalReplica, PxLocalReplicaRole};
use crowdb_paxos_kv::cluster::px_kv_store::PxKvStore;
use crowdb_paxos_kv::cluster::remote_replica::PxRemoteReplica;
use crowdb_paxos_kv::cluster::replica::{HeartbeatRequestPayload, ReplicaClient, VoteRequestPayload};
use crowdb_paxos_kv::cluster::PaxosKvServer;
use crowdb_paxos_kv::common::config::PxElectionConfig;
use crowdb_paxos_kv::paxos::roles::{PxAcceptReply, PxBallot, PxLogEntry};
use crowdb_paxos_kv::paxos::{
    membership_epoch_floor, next_election_term, term_membership_epoch, MAX_MEMBERSHIP_EPOCH,
};
use tokio_util::sync::CancellationToken;

type Members = Vec<(u64, String)>;

fn members_of(nodes: &[&Arc<PxKvStore>]) -> Members {
    nodes
        .iter()
        .map(|node| {
            (
                node.get_group(1).unwrap().local_replica().id,
                node.listen_addr().expect("node started").to_string(),
            )
        })
        .collect()
}

/// Replace `node`'s group by one of membership epoch `epoch` over `members`.
fn install(node: &Arc<PxKvStore>, epoch: u64, members: &Members) {
    let prior = node.get_group(1).expect("group exists");
    let local_id = prior.local_replica().id;
    let mut group = PxGroup::new(1, PxLocalReplica::new(local_id, PxLocalReplicaRole::Follower));
    group.set_remote_replicas(
        members
            .iter()
            .filter(|(id, _)| *id != local_id)
            .map(|(id, endpoint)| PxRemoteReplica::new(*id, endpoint.clone()))
            .collect(),
    );
    group.set_membership_epoch(epoch);
    group.set_election_config(prior.election_config());
    node.add_group_without_election(group);
    node.wire_rpc_transport();
}

/// A fourth node that knows the cluster's nodes and runs no election.
async fn start_node(cluster: &TestCluster, id: u64) -> Arc<PxKvStore> {
    let node = Arc::new(PxKvStore::new(id, "127.0.0.1:0".parse().unwrap()));
    let mut group = PxGroup::new(1, PxLocalReplica::new(id, PxLocalReplicaRole::Follower));
    group.set_remote_replicas(
        members_of(&cluster.nodes().iter().collect::<Vec<_>>())
            .into_iter()
            .map(|(id, endpoint)| PxRemoteReplica::new(id, endpoint))
            .collect(),
    );
    group.set_election_config(PxElectionConfig {
        election_driver_disabled: true,
        ..PxElectionConfig::for_tests()
    });
    node.add_group_without_election(group);
    node.start().await.expect("start node");
    node.wire_rpc_transport();
    node
}

/// Make `node` the leader of `term` without an election.
fn lead(node: &Arc<PxKvStore>, term: u64) {
    let group = node.get_group(1).unwrap();
    assert!(group.local_replica().become_candidate(term));
    group.local_replica().become_leader();
    group.stamp_proposing_term(term);
}

fn entry(term: u64, leader_id: u64, value: &[u8]) -> PxLogEntry {
    PxLogEntry {
        slot: 1,
        ballot: PxBallot::new(0, leader_id),
        term,
        payload: bytes::Bytes::from(encode_put_payload(b"key", value)).into(),
    }
}

#[test]
fn a_term_is_a_membership_epoch_and_an_election_count() {
    assert_eq!(membership_epoch_floor(0), 0);
    assert_eq!(term_membership_epoch(7), 0);
    let floor = membership_epoch_floor(3);
    assert_eq!(term_membership_epoch(floor), 3);
    assert!(floor > membership_epoch_floor(2) + u64::from(u32::MAX));
    assert_eq!(next_election_term(floor), Some(floor + 1));
    assert_eq!(term_membership_epoch(floor + 1), 3);
    // An epoch that has used all its terms does not borrow the next one's.
    assert_eq!(next_election_term(membership_epoch_floor(4) - 1), None);
    assert_eq!(
        term_membership_epoch(membership_epoch_floor(MAX_MEMBERSHIP_EPOCH)),
        MAX_MEMBERSHIP_EPOCH
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn entering_a_membership_epoch_ends_the_tenure_and_raises_the_term() {
    let cluster = start_cluster_without_drivers(&[1, 2, 3]).await;
    let node = &cluster.nodes()[0];
    let members = members_of(&cluster.nodes().iter().collect::<Vec<_>>());
    let replaced = node.get_group(1).unwrap();
    lead(node, 1);
    replaced
        .run_bulk_phase1(1, 0, 0, replaced.election_config(), CancellationToken::new())
        .await;
    assert!(replaced.leader_read_ready());
    let lockout = replaced.local_replica().vote_lockout_until();

    install(node, 1, &members);

    let installed = node.get_group(1).unwrap();
    for (which, replica) in [
        ("replaced", replaced.local_replica()),
        ("installed", installed.local_replica()),
    ] {
        assert_eq!(replica.role(), PxLocalReplicaRole::Follower, "{which} group");
        assert_eq!(replica.current_term(), membership_epoch_floor(1), "{which} group");
        assert_eq!(replica.voted_for(), None, "{which} group");
    }
    assert!(!installed.leader_read_ready());
    // The lockout protects a lease granted before the install.
    assert_eq!(installed.local_replica().vote_lockout_until(), lockout);
    for group in [&replaced, &installed] {
        assert!(matches!(
            group
                .propose(encode_put_payload(b"key", b"value"), None, None)
                .await,
            ProposeResult::NotLeader { .. }
        ));
    }
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rebuild_in_the_same_membership_epoch_keeps_the_tenure() {
    let cluster = start_cluster_without_drivers(&[1, 2, 3]).await;
    let node = &cluster.nodes()[0];
    let members = members_of(&cluster.nodes().iter().collect::<Vec<_>>());
    let replaced = node.get_group(1).unwrap();
    lead(node, 1);
    replaced
        .run_bulk_phase1(1, 0, 0, replaced.election_config(), CancellationToken::new())
        .await;

    install(node, 0, &members);

    let installed = node.get_group(1).unwrap();
    assert_eq!(installed.local_replica().role(), PxLocalReplicaRole::Leader);
    assert_eq!(installed.local_replica().current_term(), 1);
    assert!(installed.leader_read_ready());
    cluster.shutdown().await;
}

/// The replaced group and the installed one share the acceptor. A proposal
/// still in flight on the replaced group must not add this replica's accept
/// to the earlier configuration after the replica has left it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_proposal_in_flight_on_the_replaced_group_does_not_reach_its_own_acceptor() {
    let cluster = start_cluster_without_drivers(&[1, 2, 3]).await;
    let node = &cluster.nodes()[0];
    let members = members_of(&cluster.nodes().iter().collect::<Vec<_>>());
    let replaced = node.get_group(1).unwrap();
    lead(node, 1);

    install(node, 1, &members);

    let installed = node.get_group(1).unwrap();
    for group in [&replaced, &installed] {
        assert!(matches!(
            group.local_replica().on_accept(&entry(1, 1, b"value")).await,
            PxAcceptReply::TermStale { .. }
        ));
    }
    assert!(installed.local_replica().accepted_at(1).await.is_none());
    cluster.shutdown().await;
}

#[test]
fn a_restored_replica_is_at_or_above_the_lowest_term_of_its_membership_epoch() {
    let config = PxGroupConfig {
        group_id: 1,
        members: vec![PxGroupMember {
            replica_id: 1,
            endpoint: String::new(),
            voting: true,
        }],
        membership_epoch: 2,
        membership_boundary_slot: 9,
        ..PxGroupConfig::default()
    };
    // The journal holds a vote of an earlier epoch.
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);
    replica.become_follower(3);
    let mut group = PxGroup::new(1, replica);
    group.apply_config(&config);
    assert_eq!(group.local_replica().current_term(), membership_epoch_floor(2));
    assert_eq!(group.membership_boundary_slot(), 9);

    // The journal holds a vote of this epoch: it stands.
    let term = membership_epoch_floor(2) + 7;
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);
    assert!(replica.become_candidate(term));
    let mut group = PxGroup::new(1, replica);
    group.apply_config(&config);
    assert_eq!(group.local_replica().current_term(), term);
    assert_eq!(group.local_replica().voted_for(), Some(1));
}

/// A vote counts in the configuration it was asked in. A voter that has
/// entered another membership epoch neither votes nor tells its term.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vote_is_given_only_in_the_candidates_membership_epoch() {
    let cluster = start_cluster_without_drivers(&[1, 2, 3]).await;
    let (one, two) = (&cluster.nodes()[0], &cluster.nodes()[1]);
    let members = members_of(&cluster.nodes().iter().collect::<Vec<_>>());
    install(two, 1, &members);
    let candidate = one.get_group(1).unwrap();
    let voter = two.get_group(1).unwrap();
    voter.local_replica().clear_vote_lockout();
    let remote = candidate.get_remote_replica(2).unwrap();
    // A term the voter would vote for.
    let request = VoteRequestPayload {
        term: membership_epoch_floor(1) + 1,
        candidate_id: 1,
        accepted_log_tip_slot: 0,
        accepted_log_tip_term: 0,
        membership_epoch: 0,
    };

    let pre_vote = remote.send_pre_vote(request, 1).await.expect("PreVote reply");
    let vote = remote
        .send_request_vote(request, 1)
        .await
        .expect("RequestVote reply");
    for reply in [pre_vote, vote] {
        assert!(!reply.granted);
        assert_eq!(reply.term, 0);
    }
    assert_eq!(voter.local_replica().current_term(), membership_epoch_floor(1));
    assert_eq!(voter.local_replica().voted_for(), None);

    let request = VoteRequestPayload {
        membership_epoch: 1,
        ..request
    };
    assert!(
        remote
            .send_pre_vote(request, 1)
            .await
            .expect("PreVote reply")
            .granted
    );
    assert!(
        remote
            .send_request_vote(request, 1)
            .await
            .expect("RequestVote reply")
            .granted
    );
    assert_eq!(voter.local_replica().voted_for(), Some(1));
    cluster.shutdown().await;
}

/// A heartbeat carries no membership epoch. A member that has not installed
/// the next epoch takes that epoch's term from the heartbeat of its leader
/// and stays in its own epoch. A vote it then gives in its own epoch is not
/// forgotten when it installs: its term is already at the next epoch's, so
/// the install does not start a new term. A candidate of the next epoch
/// gets its vote only in a later term, and so two configurations that
/// share this member never elect two leaders in one term.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vote_given_under_the_next_epochs_term_is_kept_through_the_install() {
    let cluster = start_cluster_without_drivers(&[1, 2, 3]).await;
    let (one, two) = (&cluster.nodes()[0], &cluster.nodes()[1]);
    let members = members_of(&cluster.nodes().iter().collect::<Vec<_>>());
    install(one, 1, &members);
    let term = membership_epoch_floor(1) + 1;
    lead(one, term);
    let leader = one.get_group(1).unwrap();
    let heartbeat = HeartbeatRequestPayload {
        term,
        leader_id: 1,
        prev_log_slot: 0,
        prev_log_term: 0,
        committed_safe_slot: 0,
        lease_grant_until_ms_mono: 0,
        t_send_ms_mono: 0,
        gc_before_slot: 0,
        gc_membership_epoch: 1,
    };
    let reply = leader
        .get_remote_replica(2)
        .unwrap()
        .send_heartbeat(heartbeat, 1)
        .await
        .expect("heartbeat reply");
    assert!(reply.success);
    let voter = two.get_group(1).unwrap();
    assert_eq!(voter.membership_epoch(), 0);
    assert_eq!(voter.local_replica().current_term(), term);

    // Replica 3, in the member's epoch, asks for its vote in the next term.
    voter.local_replica().clear_vote_lockout();
    let asked = VoteRequestPayload {
        term: term + 1,
        candidate_id: 3,
        accepted_log_tip_slot: 0,
        accepted_log_tip_term: 0,
        membership_epoch: 0,
    };
    let third = cluster.nodes()[2].get_group(1).unwrap();
    let to_voter = third.get_remote_replica(2).unwrap();
    assert!(to_voter.send_request_vote(asked, 1).await.expect("vote").granted);

    install(two, 1, &members);
    let voter = two.get_group(1).unwrap();
    assert_eq!(voter.local_replica().current_term(), term + 1);
    assert_eq!(voter.local_replica().voted_for(), Some(3));
    voter.local_replica().clear_vote_lockout();
    let to_voter = leader.get_remote_replica(2).unwrap();
    let again = VoteRequestPayload {
        candidate_id: 1,
        membership_epoch: 1,
        ..asked
    };
    assert!(!to_voter.send_request_vote(again, 1).await.expect("vote").granted);
    let later = VoteRequestPayload {
        term: term + 2,
        ..again
    };
    assert!(to_voter.send_request_vote(later, 1).await.expect("vote").granted);
    cluster.shutdown().await;
}

/// Members {1, 2, 3}, then 4 joins, then 3 leaves: {1, 2, 4}.
///
/// Replicas 1 and 2 both lead in the first configuration, in terms 1 and 2:
/// replica 2 was elected by 2 and 3, and 1 never heard of it. If both kept
/// leading after the two changes, 1 could have a value chosen by 1 and 4 and
/// 2 another one by 1 and 2, since 4 never met the voters of term 2.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leaders_of_an_earlier_configuration_do_not_lead_two_changes_later() {
    let cluster = start_cluster_without_drivers(&[1, 2, 3]).await;
    let (one, two, three) = (&cluster.nodes()[0], &cluster.nodes()[1], &cluster.nodes()[2]);
    lead(one, 1);
    lead(two, 2);

    let four = start_node(&cluster, 4).await;
    let grown = members_of(&[one, two, three, &four]);
    for node in [one, two, three, &four] {
        install(node, 1, &grown);
    }
    let replaced = members_of(&[one, two, &four]);
    for node in [one, two, &four] {
        install(node, 2, &replaced);
    }

    for node in [one, two] {
        let group = node.get_group(1).unwrap();
        assert_eq!(group.local_replica().role(), PxLocalReplicaRole::Follower);
        assert!(matches!(
            group
                .propose(encode_put_payload(b"key", b"value"), None, None)
                .await,
            ProposeResult::NotLeader { .. }
        ));
    }
    four.shutdown(Duration::from_secs(1)).await;
    cluster.shutdown().await;
}

/// Members {1, 2, 3}, then 4 joins, then 3 leaves: {1, 2, 4}.
///
/// 1. First configuration: replica 2 leads term 2, elected by 2 and 3. Its
///    v2 is accepted by itself only and is not chosen.
/// 2. Third configuration: replica 1 is elected by 1 and 4, which never
///    heard of term 2. Its v1 is accepted by 1 and 4: v1 is chosen.
/// 3. Replica 1 goes down. Replica 4 leads the next term and recovers the
///    slot through Phase 1 with the promise of replica 2, which holds v2.
///
/// The slot must stay v1: the term of step 2 has to be above term 2 of the
/// first configuration although no voter of step 2 ever saw it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_value_chosen_in_a_later_configuration_outranks_an_unchosen_one_of_an_earlier() {
    let cluster = start_cluster_without_drivers(&[1, 2, 3]).await;
    let (one, two, three) = (&cluster.nodes()[0], &cluster.nodes()[1], &cluster.nodes()[2]);
    let replica = |node: &Arc<PxKvStore>| node.get_group(1).unwrap();

    lead(two, 2);
    replica(three).local_replica().become_follower(2);
    let v2 = entry(2, 2, b"v2");
    assert!(matches!(
        replica(two).local_replica().on_accept(&v2).await,
        PxAcceptReply::Accepted { .. }
    ));

    let four = start_node(&cluster, 4).await;
    let grown = members_of(&[one, two, three, &four]);
    for node in [one, two, three, &four] {
        install(node, 1, &grown);
    }
    let replaced = members_of(&[one, two, &four]);
    for node in [one, two, &four] {
        install(node, 2, &replaced);
    }

    let term = next_election_term(replica(one).local_replica().current_term()).unwrap();
    lead(one, term);
    let v1 = entry(term, 1, b"v1");
    for node in [one, &four] {
        assert!(matches!(
            replica(node).local_replica().on_accept(&v1).await,
            PxAcceptReply::Accepted { .. }
        ));
    }
    replica(one).local_replica().learn_chosen(&v1, &[]).await;

    one.shutdown(Duration::from_secs(1)).await;
    // A candidate learns the highest term of its voters before it wins.
    let seen = replica(&four)
        .local_replica()
        .current_term()
        .max(replica(two).local_replica().current_term());
    let term = next_election_term(seen).unwrap();
    lead(&four, term);
    let leader = replica(&four);
    tokio::time::timeout(
        Duration::from_secs(10),
        leader.run_bulk_phase1(term, 0, 1, leader.election_config(), CancellationToken::new()),
    )
    .await
    .expect("recovery of one slot finishes");
    assert!(leader.leader_read_ready(), "recovery chose the slot");

    for node in [two, &four] {
        let accepted = replica(node).local_replica().accepted_at(1).await.unwrap();
        assert_eq!(
            accepted.payload.to_bytes(),
            v1.payload.to_bytes(),
            "replica {} holds another value than the chosen one",
            replica(node).local_replica().id
        );
    }
    four.shutdown(Duration::from_secs(1)).await;
    cluster.shutdown().await;
}

/// A voting member that does not hold every slot up to the boundary of its
/// configuration does not stand: as the leader it could not recover them
/// with this configuration's majority. It asks nobody for a vote and keeps
/// its term. Once it holds them the same attempt makes it the leader.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_that_lacks_slots_below_its_boundary_does_not_stand() {
    let cluster = start_cluster_without_drivers(&[1, 2, 3]).await;
    let members = members_of(&cluster.nodes().iter().collect::<Vec<_>>());
    let floor = membership_epoch_floor(1);
    for node in cluster.nodes() {
        install(node, 1, &members);
        let group = node.get_group(1).unwrap();
        group.set_membership_boundary_slot(1);
        group.local_replica().restore_membership_epoch(1);
        group.local_replica().clear_vote_lockout();
    }
    let group = cluster.nodes()[0].get_group(1).unwrap();
    assert_eq!(group.local_replica().contiguous_chosen(), 0);

    group.run_election_attempt_for_tests().await;
    assert_eq!(group.local_replica().role(), PxLocalReplicaRole::Follower);
    for node in cluster.nodes() {
        let replica = node.get_group(1).unwrap();
        assert_eq!(
            replica.local_replica().current_term(),
            floor,
            "replica {} was asked for a vote",
            replica.local_replica().id
        );
        assert_eq!(replica.local_replica().voted_for(), None);
    }

    // The slot of the earlier configuration arrives, as a snapshot or the
    // catch-up of the change before brings it.
    let chosen = entry(1, 1, b"chosen");
    for node in cluster.nodes() {
        let replica = node.get_group(1).unwrap();
        replica.local_replica().learn_chosen(&chosen, &[]).await;
    }
    assert_eq!(group.local_replica().contiguous_chosen(), 1);
    group.run_election_attempt_for_tests().await;
    assert_eq!(group.local_replica().role(), PxLocalReplicaRole::Leader);
    assert_eq!(group.local_replica().current_term(), floor + 1);
    cluster.shutdown().await;
}

/// A configuration decides nothing at or below the boundary it was
/// installed with: those slots belong to configurations whose majorities it
/// need not meet. A leader that does not hold them does not recover them
/// with its own majority, and its new proposals start above the boundary.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_configuration_decides_nothing_at_or_below_its_boundary() {
    let cluster = start_cluster_without_drivers(&[1, 2, 3]).await;
    let (one, two) = (&cluster.nodes()[0], &cluster.nodes()[1]);
    let members = members_of(&cluster.nodes().iter().collect::<Vec<_>>());
    // Replica 2 holds an unchosen value of the earlier configuration.
    let stale = entry(1, 2, b"stale");
    assert!(matches!(
        two.get_group(1).unwrap().local_replica().on_accept(&stale).await,
        PxAcceptReply::Accepted { .. }
    ));
    for node in cluster.nodes() {
        install(node, 1, &members);
        node.get_group(1).unwrap().set_membership_boundary_slot(1);
    }
    let leader = one.get_group(1).unwrap();
    assert_eq!(leader.membership_boundary_report(), 1);
    // What the orchestrator reads to fix the next boundary: replica 2 has
    // seen slot 1, replica 1 reports the boundary it was installed with.
    let status = two.get_group(1).unwrap().status();
    assert_eq!(status.membership_epoch, 1);
    assert_eq!(status.membership_boundary_slot, 1);
    assert_eq!(status.membership_boundary_report, 1);
    assert_eq!(status.durable_slot, 0);

    let term = membership_epoch_floor(1) + 1;
    assert!(leader.local_replica().become_candidate(term));
    leader.finalize_leader_for_tests(term, 0, 1);
    leader
        .run_bulk_phase1(term, 0, 1, leader.election_config(), CancellationToken::new())
        .await;

    assert!(!leader.leader_read_ready(), "recovery went below the boundary");
    for node in cluster.nodes() {
        let replica = node.get_group(1).unwrap();
        let accepted = replica.local_replica().accepted_at(1).await;
        assert!(
            accepted.is_none_or(|accepted| accepted.term == 1),
            "replica {} accepted slot 1 in the later configuration",
            replica.local_replica().id
        );
    }
    assert_eq!(leader.repair_once_for_tests().await, None);

    // The members hold the slot, as the next change requires of them: the
    // leader recovers nothing below the boundary and proposes above it.
    for node in cluster.nodes() {
        let replica = node.get_group(1).unwrap();
        replica.local_replica().learn_chosen(&stale, &[]).await;
    }
    leader
        .run_bulk_phase1(term, 0, 1, leader.election_config(), CancellationToken::new())
        .await;
    assert!(leader.leader_read_ready());
    match leader
        .propose(encode_put_payload(b"key", b"value"), None, None)
        .await
    {
        ProposeResult::Chosen { slot } => assert_eq!(slot, 2),
        other => panic!("expected Chosen, got {other:?}"),
    }
    cluster.shutdown().await;
}

/// Before the next change, the leader has every slot up to the new boundary
/// decided: the members of the next configuration must hold them. Slot 2 is
/// held unchosen by replica 3 alone, which did not vote for this leader, and
/// slots 1 and 3 by nobody.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_decides_every_slot_up_to_the_next_boundary() {
    let cluster = start_cluster_without_drivers(&[1, 2, 3]).await;
    let (one, two, three) = (&cluster.nodes()[0], &cluster.nodes()[1], &cluster.nodes()[2]);
    let leader = one.get_group(1).unwrap();
    assert_eq!(leader.decide_through(3).await, DecideThrough::NotLeader);

    let held = PxLogEntry {
        slot: 2,
        ..entry(1, 3, b"held")
    };
    assert!(matches!(
        three.get_group(1).unwrap().local_replica().on_accept(&held).await,
        PxAcceptReply::Accepted { .. }
    ));
    two.get_group(1).unwrap().local_replica().become_follower(2);
    assert!(leader.local_replica().become_candidate(2));
    leader.finalize_leader_for_tests(2, 0, 0);
    leader
        .run_bulk_phase1(2, 0, 0, leader.election_config(), CancellationToken::new())
        .await;
    assert!(leader.leader_read_ready());

    // A no-op is chosen at the boundary; slots 1 and 2 are still open.
    assert_eq!(leader.decide_through(3).await, DecideThrough::Pending);
    assert_eq!(leader.local_replica().last_chosen_slot(), 3);
    while leader.repair_once_for_tests().await.is_some() {}
    assert_eq!(leader.decide_through(3).await, DecideThrough::Done);
    assert_eq!(leader.local_replica().contiguous_chosen(), 3);
    // Slot 2 is decided: the leader and its voter hold one proposal. The
    // value only replica 3 held was never chosen and may have given way.
    let decided = leader.local_replica().accepted_at(2).await.unwrap();
    let voter = two
        .get_group(1)
        .unwrap()
        .local_replica()
        .accepted_at(2)
        .await
        .unwrap();
    assert_eq!((decided.term, decided.ballot), (voter.term, voter.ballot));
    assert_eq!(decided.payload.to_bytes(), voter.payload.to_bytes());
    cluster.shutdown().await;
}
