// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::*;
use axum::{extract::Request, middleware::Next};
use crowdb_paxos_kv_server::recovery::restore::{load_local_groups, scan_backend_groups};
use tokio::sync::Notify;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_learner_recovers_the_writes_it_missed_before_promotion() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let original = ctx.kv().put(0, 1, b"before", b"joined", None).await.unwrap();
    let wired = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let target = TestNode::start_with_tree(ctx, 7, "block", |router| {
        let wired = wired.clone();
        let release = release.clone();
        router.layer(axum::middleware::from_fn(move |req: Request, next: Next| {
            let wired = wired.clone();
            let release = release.clone();
            async move {
                let registration = req.uri().path().ends_with("/remotes")
                    && !req.headers().contains_key("x-crowdb-membership-epoch");
                let response = next.run(req).await;
                if registration && response.status().is_success() {
                    wired.notify_one();
                    release.notified().await;
                }
                response
            }
        }))
    })
    .await;
    let endpoint = target.store.listen_addr().unwrap();
    let plan = kv_logical::plan_add_replica(ctx, 0, 1, 7).await.unwrap();
    let recover = async {
        tokio::time::timeout(Duration::from_secs(10), wired.notified())
            .await
            .unwrap();
        let before = reported(&target.store);
        assert!(!before.2);
        assert_eq!(
            target.store.get_group(1).unwrap().local_replica().id,
            plan.replica_id
        );
        assert!(target.store.shutdown(Duration::from_secs(5)).await.is_clean());
        assert!(tokio::net::TcpStream::connect(endpoint).await.is_err());

        let mut confirmed = vec![(b"before".to_vec(), b"joined".to_vec(), original.revision)];
        for i in 0..3u8 {
            let key = vec![b'k', i];
            let value = vec![b'v', i];
            let write = ctx.kv().put(0, 1, &key, &value, None).await.unwrap();
            confirmed.push((key, value, write.revision));
        }
        target.registry.set_port_pool(vec![endpoint.port()]);
        let groups = scan_backend_groups(&target.registry).await.unwrap();
        load_local_groups(&groups, &target.registry).await.unwrap();
        let store = target.registry.get_store(0).unwrap();
        let group = store.get_group(1).unwrap();
        let local = group.local_replica();
        assert_eq!(local.id, plan.replica_id);
        assert!(!local.voting);
        assert_eq!(group.membership_epoch(), before.1);
        let last = confirmed.last().unwrap().2;
        tokio::time::timeout(Duration::from_secs(12), local.await_apply_fence(last))
            .await
            .expect("the non-voter resolves the offline suffix in the original epoch");
        for (key, value, revision) in confirmed {
            assert_eq!(local.learner.engine_get(&key).await, Some((revision, value)));
        }
        release.notify_one();
        store
    };
    let (added, store) = tokio::join!(kv_logical::run_add_replica(ctx, &plan, &|_, _| {}), recover);
    added.unwrap();
    assert!(store.get_group(1).unwrap().local_replica().voting);
    assert_eq!(record(ctx).await.installation, GroupMembershipState::Ready);
    store.shutdown(Duration::from_secs(5)).await;
}
