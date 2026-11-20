// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! A replica that joins a group catches up as a non-voting member of the
//! configuration that already exists, in that configuration's membership
//! epoch.
//!
//! It receives what the leader proposes and resolves what it missed against
//! the voting members. Until an install promotes it, it is not a member of
//! that configuration: it does not stand, does not vote and counts in no
//! quorum, or the epoch would see majorities of the next configuration.
//!
//! Members are registered the way the management API registers them: a new
//! group replaces the old one in the store, in the same membership epoch.

use std::sync::Arc;
use std::time::Duration;

use crate::common::cluster::{
    start_cluster, start_cluster_no_leader_relaxed, start_cluster_without_drivers, TestCluster,
};
use crate::test_util::encode_put_payload;
use crowdb_paxos_kv::cluster::group::{ProposeResult, PxGroup};
use crowdb_paxos_kv::cluster::group_config::{PxGroupConfig, PxGroupMember};
use crowdb_paxos_kv::cluster::group_election::LeaderElection;
use crowdb_paxos_kv::cluster::group_resolve::ResolveStep;
use crowdb_paxos_kv::cluster::local_replica::{PxLocalReplica, PxLocalReplicaRole};
use crowdb_paxos_kv::cluster::node_config::NodeConfigStore;
use crowdb_paxos_kv::cluster::px_kv_store::PxKvStore;
use crowdb_paxos_kv::cluster::remote_replica::PxRemoteReplica;
use crowdb_paxos_kv::cluster::replica::{ReplicaClient, VoteRequestPayload};
use crowdb_paxos_kv::cluster::PaxosKvServer;
use crowdb_paxos_kv::common::config::PxElectionConfig;
use crowdb_paxos_kv::paxos::roles::{Acceptor, Learner, PxBallot, PxLogEntry};

/// `(replica id, endpoint, voting)` of a member as another member wires it.
type Member = (u64, String, bool);

fn member(node: &Arc<PxKvStore>, voting: bool) -> Member {
    (
        node.get_group(1).unwrap().local_replica().id,
        node.listen_addr().expect("node started").to_string(),
        voting,
    )
}

/// Replace `node`'s group by one that knows `members`, in the membership
/// epoch the node is in. The local replica votes if `voting`.
fn register(node: &Arc<PxKvStore>, voting: bool, members: &[Member]) {
    let prior = node.get_group(1).expect("group exists");
    let local_id = prior.local_replica().id;
    let mut group = PxGroup::new(
        1,
        PxLocalReplica::new(local_id, PxLocalReplicaRole::Follower).with_voting(voting),
    );
    group.set_remote_replicas(
        members
            .iter()
            .filter(|(id, _, _)| *id != local_id)
            .map(|(id, endpoint, voting)| PxRemoteReplica::new(*id, endpoint.clone()).with_voting(*voting))
            .collect(),
    );
    group.set_membership_epoch(prior.membership_epoch());
    group.set_election_config(prior.election_config());
    node.add_group(group);
    node.wire_rpc_transport();
}

/// A started node whose replica does not vote and knows no member yet.
async fn start_joining_node(id: u64, election: PxElectionConfig) -> Arc<PxKvStore> {
    let node = Arc::new(PxKvStore::new(id, "127.0.0.1:0".parse().unwrap()));
    let mut group = PxGroup::new(
        1,
        PxLocalReplica::new(id, PxLocalReplicaRole::Follower).with_voting(false),
    );
    group.set_election_config(election);
    node.add_group_without_election(group);
    node.start().await.expect("start joining node");
    node
}

async fn elected(cluster: &TestCluster) -> Arc<PxKvStore> {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(node) = cluster.elected_leader() {
                if node.get_group(1).unwrap().leader_read_ready() {
                    return Arc::clone(node);
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a leader is elected")
}

/// Have the group of `leader` choose `count` writes named after `prefix`.
async fn put(leader: &Arc<PxKvStore>, prefix: &str, count: usize) {
    for index in 0..count {
        let key = format!("{prefix}-{index}");
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let group = leader.get_group(1).unwrap();
                if let ProposeResult::Chosen { .. } = group
                    .propose(encode_put_payload(key.as_bytes(), b"value"), None, None)
                    .await
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{key} is chosen"));
    }
}

async fn shutdown(node: &Arc<PxKvStore>) {
    let _ = node.shutdown(Duration::from_secs(5)).await;
}

/// The joining replica starts from a snapshot and the group goes on before
/// its members know of it: it starts three slots behind. Once registered it
/// resolves those slots, receives what is proposed from then on, and the
/// leader keeps its tenure.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_joining_replica_that_starts_behind_catches_up_in_the_members_epoch() {
    let cluster = start_cluster_no_leader_relaxed(&[1, 2]).await;
    let leader = elected(&cluster).await;
    let leader_group = || leader.get_group(1).unwrap();
    put(&leader, "before", 3).await;

    let joining = start_joining_node(3, leader_group().election_config()).await;
    let start = joining
        .get_group(1)
        .unwrap()
        .join_via_snapshot(&leader.listen_addr().unwrap().to_string())
        .await
        .expect("the snapshot is imported");
    put(&leader, "behind", 3).await;
    assert!(leader_group().local_replica().contiguous_applied() >= start + 3);
    let term = leader_group().local_replica().current_term();
    let epoch = leader_group().membership_epoch();

    let voters: Vec<Member> = cluster.nodes().iter().map(|node| member(node, true)).collect();
    let mut with_joining = voters.clone();
    with_joining.push(member(&joining, false));
    for node in cluster.nodes() {
        register(node, true, &with_joining);
    }
    register(&joining, false, &voters);
    put(&leader, "registered", 3).await;

    let joined = || joining.get_group(1).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while joined().local_replica().contiguous_applied()
            < leader_group().local_replica().contiguous_applied()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the joining replica reaches the leader's applied slot");
    for prefix in ["before", "behind", "registered"] {
        for index in 0..3 {
            let key = format!("{prefix}-{index}");
            assert!(
                joined()
                    .local_replica()
                    .learner
                    .engine_get(key.as_bytes())
                    .await
                    .is_some(),
                "the joining replica misses {key}"
            );
        }
    }
    assert!(leader_group().local_replica().is_leader());
    assert_eq!(leader_group().local_replica().current_term(), term);
    assert_eq!(joined().membership_epoch(), epoch);
    assert_eq!(joined().local_replica().role(), PxLocalReplicaRole::Follower);
    assert!(!joined().local_replica().voting);

    shutdown(&joining).await;
    cluster.shutdown().await;
}

/// No member sends a heartbeat. The voting members have no election driver,
/// so the only replica whose election deadline fires is the non-voting one:
/// it stays a follower and asks nobody for a vote.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_non_voting_replica_does_not_stand_when_no_leader_is_heard() {
    let cluster = start_cluster_without_drivers(&[1, 2, 3]).await;
    let election = PxElectionConfig::for_tests();
    let joining = start_joining_node(4, election).await;
    let voters: Vec<Member> = cluster.nodes().iter().map(|node| member(node, true)).collect();
    let mut with_joining = voters.clone();
    with_joining.push(member(&joining, false));
    for node in cluster.nodes() {
        register(node, true, &with_joining);
    }
    register(&joining, false, &voters);

    // Several election deadlines of the non-voting replica pass.
    tokio::time::sleep(Duration::from_millis(election.election_max_ms * 8)).await;

    let replica = joining.get_group(1).unwrap();
    assert_eq!(replica.local_replica().role(), PxLocalReplicaRole::Follower);
    assert_eq!(replica.local_replica().current_term(), 0);
    for node in cluster.nodes() {
        let voter = node.get_group(1).unwrap();
        assert_eq!(
            voter.local_replica().current_term(),
            0,
            "a voter was asked for a vote"
        );
        assert_eq!(voter.local_replica().voted_for(), None);
    }
    // The same attempt, made directly.
    replica.run_election_attempt_for_tests().await;
    assert_eq!(replica.local_replica().role(), PxLocalReplicaRole::Follower);
    assert!(!replica.local_replica().become_candidate(1));

    shutdown(&joining).await;
    cluster.shutdown().await;
}

/// A candidate that takes the joining replica for a voter gets no vote from
/// it; the same request is granted once the replica votes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_non_voting_replica_grants_neither_a_pre_vote_nor_a_vote() {
    let cluster = start_cluster_without_drivers(&[1, 2]).await;
    let joining = start_joining_node(
        3,
        PxElectionConfig {
            election_driver_disabled: true,
            ..PxElectionConfig::for_tests()
        },
    )
    .await;
    let voters: Vec<Member> = cluster.nodes().iter().map(|node| member(node, true)).collect();
    let mut with_joining = voters.clone();
    with_joining.push(member(&joining, false));
    let candidate_node = &cluster.nodes()[0];
    register(candidate_node, true, &with_joining);
    register(&joining, false, &voters);
    let candidate = candidate_node.get_group(1).unwrap();
    let remote = candidate.get_remote_replica(3).unwrap();
    let request = VoteRequestPayload {
        term: 1,
        candidate_id: 1,
        accepted_log_tip_slot: 0,
        accepted_log_tip_term: 0,
        membership_epoch: 0,
    };

    let replica = joining.get_group(1).unwrap();
    replica.local_replica().clear_vote_lockout();
    let pre_vote = remote.send_pre_vote(request, 1).await.expect("PreVote reply");
    let vote = remote
        .send_request_vote(request, 1)
        .await
        .expect("RequestVote reply");
    assert!(!pre_vote.granted);
    assert!(!vote.granted);
    assert_eq!(replica.local_replica().current_term(), 0);
    assert_eq!(replica.local_replica().voted_for(), None);

    register(&joining, true, &voters);
    let replica = joining.get_group(1).unwrap();
    replica.local_replica().clear_vote_lockout();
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
    assert_eq!(replica.local_replica().voted_for(), Some(1));

    shutdown(&joining).await;
    cluster.shutdown().await;
}

/// Slot 1 is chosen by the two voting members. The joining replica knows the
/// slot is decided and hears one of them only: one voting member is no
/// majority of two, and the joining replica's own reply is no vote.
#[tokio::test]
async fn a_joining_replica_resolves_nothing_with_the_reply_of_one_voting_member_of_two() {
    let cluster = start_cluster(&[1, 2], 1).await;
    let chosen = PxLogEntry {
        slot: 1,
        ballot: PxBallot::new(0, 1),
        term: 0,
        payload: bytes::Bytes::from(encode_put_payload(b"key", b"value")).into(),
    };
    for node in cluster.nodes() {
        let replica = node.get_group(1).unwrap();
        replica.local_replica().acceptor.accept(&chosen).await;
        replica
            .local_replica()
            .acceptor
            .mark_accepted_durable(chosen.slot, chosen.number());
    }
    let leader = cluster.leader().get_group(1).unwrap();
    leader.local_replica().learner.learn(chosen.clone(), &[]).await;

    let mut group = PxGroup::new(
        1,
        PxLocalReplica::new(3, PxLocalReplicaRole::Follower).with_voting(false),
    );
    group.set_remote_replicas(
        cluster
            .nodes()
            .iter()
            .map(|node| {
                let (id, endpoint, voting) = member(node, true);
                PxRemoteReplica::new(id, endpoint).with_voting(voting)
            })
            .collect(),
    );
    let group = Arc::new(group);
    assert_eq!(group.quorum(), 2);
    let transport = cluster.leader().rpc_transport().unwrap();
    group
        .get_remote_replica(1)
        .unwrap()
        .set_rpc_transport(Arc::clone(&transport));
    group.note_missing_chosen_for_tests(1);

    // The reply tells what its sender applied, which is all the first step
    // learns. No step proves the slot.
    group.resolve_step_for_tests().await;
    assert_eq!(group.resolve_step_for_tests().await, ResolveStep::Stalled);
    assert_eq!(group.resolve_range_for_tests(1, 1, 0).await.proven, 0);
    assert!(!group.local_replica().learner.is_chosen(1));
    assert_eq!(group.local_replica().contiguous_applied(), 0);

    // The other voting member answers as well.
    group.get_remote_replica(2).unwrap().set_rpc_transport(transport);
    assert_eq!(group.resolve_step_for_tests().await, ResolveStep::Progress);
    tokio::time::timeout(Duration::from_secs(3), group.local_replica().await_apply_fence(1))
        .await
        .expect("the chosen value is applied");
    assert_eq!(
        group.local_replica().learner.engine_get(b"key").await,
        Some((1, b"value".to_vec()))
    );
    group.shutdown(Duration::from_secs(3)).await;
    cluster.shutdown().await;
}

/// The leader and a voting member that does not answer: the accept of the
/// non-voting member is written and answered, and is no second vote.
#[tokio::test]
async fn an_accept_of_a_non_voting_member_does_not_count_toward_the_quorum() {
    let _network = crate::common::net_lock::lock().await;
    let joining = start_joining_node(
        2,
        PxElectionConfig {
            election_driver_disabled: true,
            ..PxElectionConfig::for_tests()
        },
    )
    .await;
    let leader = Arc::new(PxKvStore::new(1, "127.0.0.1:0".parse().unwrap()));
    let mut group = PxGroup::new(1, PxLocalReplica::new(1, PxLocalReplicaRole::Leader));
    group.set_remote_replicas(vec![
        PxRemoteReplica::new(2, joining.listen_addr().unwrap().to_string()).with_voting(false),
        PxRemoteReplica::new(3, "127.0.0.1:1".into()),
    ]);
    leader.add_group_without_election(group);
    leader.start().await.unwrap();
    leader.wire_rpc_transport();
    let group = leader.get_group(1).unwrap();
    assert_eq!(group.quorum(), 2);

    let proposed = tokio::time::timeout(
        Duration::from_secs(2),
        group.propose(encode_put_payload(b"key", b"value"), None, None),
    )
    .await;
    assert!(
        !matches!(proposed, Ok(ProposeResult::Chosen { .. })),
        "the accept of a non-voting member made a quorum"
    );
    assert!(!group.local_replica().learner.is_chosen(1));
    let accepted = joining
        .get_group(1)
        .unwrap()
        .local_replica()
        .accepted_at(1)
        .await
        .expect("the non-voting member accepted the proposal");
    assert_eq!(accepted.ballot, PxBallot::new(0, 1));

    for node in [&leader, &joining] {
        let _ = node.get_group(1).unwrap().shutdown(Duration::from_secs(1)).await;
        node.stop();
        node.join().await;
    }
}

/// A replica that restarts before its promotion comes back non-voting: the
/// flag is part of the local configuration.
#[tokio::test]
async fn the_voting_flag_of_the_local_replica_is_read_back_with_its_configuration() {
    let config = |voting| PxGroupConfig {
        group_id: 1,
        members: vec![
            PxGroupMember {
                replica_id: 1,
                endpoint: "127.0.0.1:1".into(),
                voting: true,
            },
            PxGroupMember {
                replica_id: 2,
                endpoint: "127.0.0.1:2".into(),
                voting: true,
            },
            PxGroupMember {
                replica_id: 3,
                endpoint: "127.0.0.1:3".into(),
                voting,
            },
        ],
        membership_epoch: 2,
        membership_boundary_slot: 9,
        ..PxGroupConfig::default()
    };
    let restored = |config: &PxGroupConfig| {
        let mut group = PxGroup::new(1, PxLocalReplica::new(3, PxLocalReplicaRole::Follower));
        group.apply_config(config);
        group
    };

    let joining = restored(&config(false));
    assert!(!joining.local_replica().voting);
    assert_eq!(
        joining.quorum(),
        2,
        "the majority is one of the two voting members"
    );
    assert!(!joining.status().local_replica.voting);
    assert_eq!(joining.membership_epoch(), 2);
    assert_eq!(joining.membership_boundary_slot(), 9);

    let promoted = restored(&config(true));
    assert!(promoted.local_replica().voting);
    assert_eq!(promoted.quorum(), 2);

    // A configuration written before the replica had an entry of its own.
    let mut without_local = config(true);
    without_local.members.pop();
    assert!(restored(&without_local).local_replica().voting);

    // What a joining replica persists is what it reads back.
    let dir = crowdb_test_harness::test_dirs::tempdir_in_test_data("learner-catch-up");
    let store = NodeConfigStore::new(dir.path());
    let mut joining = joining;
    joining.set_node_config_store(store.clone(), 7, 1);
    joining.persist_config_strict().await.expect("persist");
    let persisted = store.load_group(7, 1).await.expect("load").expect("group entry");
    let local = persisted
        .members
        .iter()
        .find(|member| member.replica_id == 3)
        .expect("local entry");
    assert!(!local.voting);
    assert!(!restored(&persisted).local_replica().voting);
}
