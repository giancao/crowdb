// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{
    default_metadata::TestDefaultMetadata, installs_answered_with, leader_among, operations, record,
    removed_in_its_place, replica_ids, submission, waiting_for_a_node, GroupMembershipState,
    GroupOperationKind, KvGroupMutation, KvReadConsistency, PxKvStore, TestNode,
};
use axum::{extract::Request, middleware::Next};
use crowdb_paxos_kv::cluster::{group::PxGroup, PaxosKvServer};
use std::{
    fs,
    path::PathBuf,
    sync::{
        atomic::{AtomicU16, Ordering},
        Arc,
    },
    time::Duration,
};

async fn write(stores: &[&Arc<PxKvStore>], key: &[u8], value: &[u8]) -> u64 {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let leader = leader_among(stores).await;
            let put = KvGroupMutation::Put {
                key: key.to_vec().into(),
                value: value.to_vec().into(),
            };
            if let Ok(write) = operations(leader).write(&[put], None).await {
                return write.chosen_slot;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

async fn checkpoint(stores: &[&Arc<PxKvStore>], slot: u64) {
    for store in stores {
        let group = store.get_group(1).unwrap();
        tokio::time::timeout(
            Duration::from_secs(8),
            group.local_replica().await_apply_fence(slot),
        )
        .await
        .unwrap();
        assert!(group.persist_on_request().await.unwrap() >= slot);
    }
}

fn snapshot(stage: &str, group: &PxGroup) -> Vec<(u64, u64, PathBuf, u64)> {
    let local = group.local_replica();
    let wal = local.wal().unwrap();
    let dirs = wal.disk_group_paths();
    let segments: Vec<_> = wal
        .index()
        .segments_snapshot()
        .iter()
        .map(|m| {
            let path = dirs[m.disk_idx].join(format!("seg-{:07}.ck", m.segment_id));
            let bytes = fs::metadata(&path).unwrap().len();
            (m.segment_id, m.max_slot, path, bytes)
        })
        .collect();
    eprintln!(
        "{stage}: id={}, epoch={}, applied={}, root={:?}, snapshot={}, certificate={}, gc={}, segments={:?}",
        local.id,
        group.membership_epoch(),
        local.contiguous_applied(),
        local.learner.engine().oldest_retained_coverage(),
        wal.snapshot_slot(),
        group.reclamation_certificate_for_tests(),
        group.local_reclamation_slot_for_tests(),
        segments
            .iter()
            .map(|(id, slot, _, bytes)| (id, slot, bytes))
            .collect::<Vec<_>>()
    );
    segments
}

async fn join_before_stopping_voter(ctx: &super::OpContext, offline: Arc<PxKvStore>) -> TestNode {
    // Node 7 may supply the snapshot. Stop its consensus service after the
    // learner is wired and before any voter can install the new epoch, so
    // the new leader cannot receive even one retention report from it.
    TestNode::start_layered(ctx, 11, |router| {
        router.layer(axum::middleware::from_fn(move |req: Request, next: Next| {
            let offline = offline.clone();
            async move {
                let wired = req.method() == axum::http::Method::POST
                    && req.uri().path() == "/stores/0/groups/1/remotes"
                    && !req.headers().contains_key("x-crowdb-membership-epoch");
                let response = next.run(req).await;
                if wired && response.status().is_success() {
                    offline.stop();
                    offline.join().await;
                }
                response
            }
        }))
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sealed_files_are_reclaimed_after_an_unreported_voter_leaves() {
    let refused = Arc::new(AtomicU16::new(0));
    let fixture = TestDefaultMetadata::start_configured(
        &[2, 7, 9],
        |node, router| {
            if node == 7 {
                installs_answered_with(&refused)(router)
            } else {
                router
            }
        },
        |cfg| {
            cfg.wal.wal_segment_size = 4096;
            cfg.wal.wal_min_retention_secs = 0;
            cfg.crowtree_store_kind = "block".into();
            cfg.tree.tuning.min_retained_roots = 2;
            cfg.tree.tuning.root_retention_duration_ms = 0;
            cfg.election.maintenance_tick_ms = 60_000;
        },
    )
    .await;
    tokio::time::timeout(Duration::from_secs(15), async {
        while !fixture.ensure().await.unwrap() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let ctx = &fixture.authority.ctx;
    ctx.sysmd().add_store(0, &[2, 7, 9]).await.unwrap();
    let eleven = join_before_stopping_voter(ctx, fixture.stores[1].clone()).await;
    let before = record(ctx).await;
    let stores = fixture.stores.iter().collect::<Vec<_>>();
    let old_root = write(&stores, b"seed", b"first checkpoint").await;
    checkpoint(&stores, old_root).await;
    let mut witness = 0;
    for n in 1..=14 {
        witness = write(&stores, b"witness", &[n; 2048]).await;
    }
    let observed = stores[0];
    let group = observed.get_group(1).unwrap();
    tokio::time::timeout(
        Duration::from_secs(8),
        group.local_replica().await_apply_fence(witness),
    )
    .await
    .unwrap();
    group.local_replica().wal().unwrap().seal_all().await.unwrap();
    let original: Vec<_> = snapshot("before install", &group)
        .into_iter()
        .filter(|(_, max, _, _)| *max > old_root && *max < witness)
        .collect();
    assert!(original.len() >= 3, "{original:?}");
    drop(group);

    checkpoint(&[stores[1]], witness).await;
    refused.store(503, Ordering::SeqCst);
    submission::submit(
        &ctx.membership_ops(),
        0,
        1,
        GroupOperationKind::AddReplica { node_id: 11 },
    )
    .await
    .unwrap();
    let waiting = waiting_for_a_node(ctx).await;
    let installed = [stores[0], stores[2], &eleven.store];
    let leader = leader_among(&installed).await.get_group(1).unwrap();
    assert_eq!(leader.membership_epoch(), before.epoch + 1);
    assert_eq!(leader.reclamation_certificate_for_tests(), 0);
    snapshot("installing leader", &leader);
    drop(leader);
    let group = observed.get_group(1).unwrap();
    group.run_maintenance_pass_for_tests().await;
    assert_eq!(group.local_reclamation_slot_for_tests(), 0);
    snapshot("installing", &group);
    for (_, _, path, size) in &original {
        assert_eq!(fs::metadata(path).unwrap().len(), *size);
    }
    drop(group);

    let absent = stores[1].get_group(1).unwrap().local_replica().id;
    removed_in_its_place(ctx, waiting, absent).await;
    let ready = record(ctx).await;
    assert_eq!(ready.installation, GroupMembershipState::Ready);
    assert_eq!(ready.epoch, before.epoch + 2);
    assert!(!replica_ids(&ready).contains(&absent));
    let group = observed.get_group(1).unwrap();
    assert_eq!(
        group.local_replica().learner.engine().oldest_retained_coverage(),
        Some(old_root)
    );
    assert!(group.local_reclamation_slot_for_tests() <= old_root);
    group.run_maintenance_pass_for_tests().await;
    snapshot("ready", &group);
    for (_, _, path, size) in &original {
        assert_eq!(fs::metadata(path).unwrap().len(), *size);
    }
    drop(group);

    reclaim(&installed, observed, witness, original).await;
}

async fn reclaim(
    installed: &[&Arc<PxKvStore>],
    observed: &PxKvStore,
    witness: u64,
    original: Vec<(u64, u64, PathBuf, u64)>,
) {
    for n in 0..3 {
        let slot = write(installed, b"checkpoint", &[n]).await;
        checkpoint(installed, slot).await;
    }
    let group = observed.get_group(1).unwrap();
    tokio::time::timeout(Duration::from_secs(12), async {
        while group.local_reclamation_slot_for_tests() < witness {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("heartbeats certify the surviving voters' roots");
    let leader = leader_among(installed).await.get_group(1).unwrap();
    assert!(leader.reclamation_certificate_for_tests() >= witness);
    snapshot("surviving leader", &leader);
    let wal = group.local_replica().wal().unwrap();
    let sealed = wal.index().segments_snapshot();
    let term = sealed
        .iter()
        .max_by_key(|s| (s.max_term, s.segment_id))
        .unwrap()
        .segment_id;
    let vote = sealed
        .iter()
        .filter_map(|s| s.vote_term.map(|t| (t, s.segment_id)))
        .max()
        .map(|(_, id)| id);
    eprintln!("GC keeps highest-term segment {term} and latest-vote segment {vote:?}");
    group.run_maintenance_pass_for_tests().await;
    let left = snapshot("after checkpoint and GC", &group);
    assert!(left.iter().any(|(id, _, _, _)| *id == term));
    if let Some(vote) = vote {
        assert!(left.iter().any(|(id, _, _, _)| *id == vote));
    }
    let mut count = 0;
    for (id, _, path, _) in original {
        if id != term && Some(id) != vote {
            assert!(!path.try_exists().unwrap(), "retained eligible segment {id}");
            count += 1;
        }
    }
    assert!(count >= 3);
    eprintln!("GC removed {count} original data segments");
    for store in installed {
        let read = operations(store)
            .get(b"witness", KvReadConsistency::MinAppliedSlot(witness))
            .await
            .unwrap();
        assert_eq!(read.revision, witness);
        assert_eq!(read.value.unwrap().as_ref(), &[14; 2048]);
    }
}
