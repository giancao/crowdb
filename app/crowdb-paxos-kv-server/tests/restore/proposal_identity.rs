// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::voters::{config, elect, open, put, voters, WAIT};
use crowdb_paxos_kv::{
    cluster::{node_config::NodeConfigStore, replica::ReplicaClient, PxLocalReplicaRole, PxRemoteReplica},
    paxos::roles::{PxAcceptReply, PxBallot, PxLogEntry},
    rpc::PxRpcTransport,
};
use std::{fs, os::unix::process::ExitStatusExt, path::Path, process::Command, sync::Arc};

const ROOT: &str = "CROWDB_TEST_PROPOSAL_ROOT";
const TEST: &str = "proposal_identity::the_restarted_leader_needs_a_new_term_to_propose";

async fn seed(root: &Path) {
    let stores = voters(root).await;
    let leader = stores[0].get_group(1).unwrap();
    elect(&leader).await;
    let slot = put(&stores[0], b"original", b"chosen").await.unwrap();
    let before = leader.local_replica().accepted_at(slot).await.unwrap();
    let mut accepted = 0;
    for store in &stores {
        let group = store.get_group(1).unwrap();
        if group.local_replica().accepted_at(slot).await.as_ref() == Some(&before) {
            accepted += 1;
        }
        group.local_replica().wal().unwrap().seal_all().await.unwrap();
        assert_eq!(group.local_replica().learner.engine().resume_from_slot(), 0);
    }
    assert!(accepted >= 2);
    let identity = (
        slot,
        before.term,
        before.ballot.round,
        before.ballot.leader_id,
        before.payload.to_bytes().to_vec(),
    );
    fs::write(root.join("chosen.json"), serde_json::to_vec(&identity).unwrap()).unwrap();
    let status = Command::new("kill")
        .args(["-KILL", &std::process::id().to_string()])
        .status();
    panic!("seed survived SIGKILL: {status:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_restarted_leader_needs_a_new_term_to_propose() {
    let _ = crowdb_common::logging::init_console_logging("warn");
    if let Some(root) = std::env::var_os(ROOT) {
        seed(Path::new(&root)).await;
        return;
    }
    let tmp = crowdb_test_harness::test_dirs::tempdir_in_test_data("cold-proposal-identity");
    let root = tmp.path();
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", TEST, "--nocapture"])
        .env(ROOT, root)
        .status()
        .unwrap();
    assert_eq!(status.signal(), Some(9));
    let (slot, term, round, leader_id, bytes): (u64, u64, u64, u64, Vec<u8>) =
        serde_json::from_slice(&fs::read(root.join("chosen.json")).unwrap()).unwrap();
    let old = PxLogEntry {
        slot,
        term,
        ballot: PxBallot::new(round, leader_id),
        payload: bytes.into(),
    };
    let first = open(config(root, 1)).await;
    let candidate = first.get_group(1).unwrap();
    let replica = candidate.local_replica();
    assert_eq!(replica.role(), PxLocalReplicaRole::Follower);
    assert_eq!(replica.current_term_snapshot(), old.term);
    assert_eq!(replica.accepted_at(slot).await, Some(old.clone()));
    assert_eq!(replica.contiguous_applied(), 0);
    candidate.run_election_attempt_for_tests().await;
    assert!(!replica.is_leader() && put(&first, b"unconfirmed", b"x").await.is_err());
    assert_eq!(replica.learner.engine_get(b"original").await, None);

    let second = open(config(root, 2)).await;
    elect(&candidate).await;
    let fresh = put(&first, b"after", b"new term").await.unwrap();
    assert!(fresh > slot);
    let next = replica.accepted_at(fresh).await.unwrap();
    assert_eq!(next.ballot.leader_id, old.ballot.leader_id);
    assert!(next.term > old.term && next.number() > old.number());
    eprintln!(
        "cold leader: old slot={slot} number={:?}, new slot={fresh} number={:?}",
        old.number(),
        next.number()
    );
    let history = replica.accepted_at(slot).await.unwrap();
    assert_eq!(history.payload, old.payload);
    assert!(history.number() >= old.number());
    let cfg = NodeConfigStore::new(config(root, 1).config_root)
        .load_group(0, 1)
        .await
        .unwrap()
        .unwrap();
    let endpoint = &cfg.members.iter().find(|m| m.replica_id == 1).unwrap().endpoint;
    let remote = PxRemoteReplica::new(1, endpoint.clone());
    remote.set_rpc_transport(Arc::new(PxRpcTransport::with_peer_discovery_for_tests()));
    let reply = remote
        .send_accept(&old, 1, candidate.membership_epoch())
        .await
        .unwrap();
    assert!(
        matches!(
            reply,
            PxAcceptReply::TermStale { .. } | PxAcceptReply::Decided { .. }
        ),
        "{reply:?}"
    );
    assert_eq!(replica.accepted_at(slot).await, Some(history));
    assert_eq!(replica.contiguous_applied(), fresh);
    assert_eq!(
        replica.learner.engine_get(b"original").await,
        Some((slot, b"chosen".to_vec()))
    );
    assert_eq!(replica.learner.engine_get(b"unconfirmed").await, None);
    first.shutdown(WAIT).await;
    second.shutdown(WAIT).await;
}
