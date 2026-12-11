// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::test_util::encode_put_payload;
use crowdb_paxos_kv::{
    cluster::{
        group::PxGroup, PaxosKvServer, PxKvStore, PxLocalReplica, PxLocalReplicaRole, PxRemoteReplica,
    },
    paxos::roles::{PxAcceptReply, PxBallot, PxLogEntry},
    wal::{IoBackend, MemBlockDevice, WalConfig, WalEngine},
};
use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual gap recovery measurement over loopback"]
async fn a_follower_catches_up_while_the_original_leader_is_reachable() {
    let slots = std::env::var("CROWDB_TEST_GAP_SLOTS").map_or(1025, |value| value.parse::<u64>().unwrap());
    assert!(slots > 0);
    let mut stores = Vec::new();
    let mut disks = Vec::new();
    for id in 1..=3 {
        let store = Arc::new(PxKvStore::new(id, "127.0.0.1:0".parse().unwrap()));
        store.start().await.unwrap();
        stores.push(store);
        disks.push(MemBlockDevice::new());
    }
    for (index, store) in stores.iter().enumerate() {
        let id = index as u64 + 1;
        let role = if id == 1 {
            PxLocalReplicaRole::Leader
        } else {
            PxLocalReplicaRole::Follower
        };
        let mut replica = PxLocalReplica::new(id, role);
        replica.become_follower(1);
        if id == 1 {
            replica.become_leader();
        }
        replica.set_believed_leader(1);
        let wal = WalEngine::create(
            Arc::new(IoBackend::MemBlock(disks[index].clone())),
            WalConfig::with_root(PathBuf::from(format!("/gap-{id}"))),
            1,
        )
        .await
        .unwrap();
        replica.set_wal(wal);
        let mut group = PxGroup::new(1, replica);
        group.set_remote_replicas(
            stores
                .iter()
                .enumerate()
                .filter(|(i, _)| *i != index)
                .map(|(i, peer)| PxRemoteReplica::new(i as u64 + 1, peer.listen_addr().unwrap().to_string()))
                .collect(),
        );
        store.add_group_without_election(group);
    }
    let sources = [stores[0].get_group(1).unwrap(), stores[1].get_group(1).unwrap()];
    assert!(sources[0].local_replica().is_leader());
    for slot in 1..=slots {
        let entry = PxLogEntry {
            slot,
            term: 1,
            ballot: PxBallot::new(0, 1),
            payload: encode_put_payload(b"witness", &slot.to_le_bytes()).into(),
        };
        for source in &sources {
            assert!(matches!(
                source.local_replica().on_accept(&entry).await,
                PxAcceptReply::Accepted { .. }
            ));
        }
        for source in &sources {
            source.local_replica().learn_chosen(&entry, &[]).await;
        }
    }
    for source in &sources {
        tokio::time::timeout(
            Duration::from_secs(20),
            source.local_replica().await_apply_fence(slots),
        )
        .await
        .unwrap();
    }
    let lagging = stores[2].get_group(1).unwrap();
    assert_eq!(lagging.local_replica().contiguous_applied(), 0);
    for slot in 1..=slots {
        lagging.note_missing_chosen_for_tests(slot);
    }
    let before = disks[2].write_count();
    let started = Instant::now();
    lagging.start_resolve_driver().await;
    tokio::time::timeout(
        Duration::from_secs(60),
        lagging.local_replica().await_apply_fence(slots),
    )
    .await
    .unwrap();
    let elapsed = started.elapsed();
    assert_eq!(
        lagging.local_replica().learner.engine_get(b"witness").await,
        Some((slots, slots.to_le_bytes().to_vec()))
    );
    let writes = disks[2].write_count() - before;
    eprintln!(
        "gap_slots={slots} value_bytes=8 elapsed_us={} follower_writes={writes}",
        elapsed.as_micros()
    );
    assert_eq!(writes, 0);
    for store in stores {
        store.shutdown(Duration::from_secs(5)).await;
    }
}
