// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::*;
use axum::{extract::Request, middleware::Next, response::IntoResponse};
use std::{sync::Mutex, time::Instant};

// A real node on a real clock. Each failed request is answered promptly, so
// the time between arrivals includes the client's backoff and its HTTP work.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "runs a recorded install through two five-minute retry intervals"]
async fn an_install_retries_at_five_minutes_until_the_same_epoch_completes() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let arrivals = Arc::new(Mutex::new(Vec::new()));
    let delays_ms = [
        200u64, 400, 800, 1600, 3_200, 6_400, 12_800, 25_600, 51_200, 102_400, 204_800, 300_000, 300_000,
    ];
    let target = TestNode::start_layered(ctx, 7, |router| {
        let arrivals = arrivals.clone();
        router.layer(axum::middleware::from_fn(move |req: Request, next: Next| {
            let arrivals = arrivals.clone();
            async move {
                if let Some(value) = req.headers().get("x-crowdb-membership-epoch") {
                    let epoch = value.to_str().unwrap().parse::<u64>().unwrap();
                    let count = {
                        let mut arrivals = arrivals.lock().unwrap();
                        arrivals.push((Instant::now(), epoch));
                        arrivals.len()
                    };
                    eprintln!("install request {count}, epoch {epoch}");
                    if count <= delays_ms.len() {
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                }
                next.run(req).await
            }
        }))
    })
    .await;
    let until_waiting = async {
        while arrivals.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let installing = record(ctx).await;
        assert!(matches!(
            installing.installation,
            GroupMembershipState::Installing { .. }
        ));
        installing
    };
    let (id, installing) = tokio::time::timeout(Duration::from_secs(1100), async {
        tokio::join!(kv_logical::add_replica(ctx, 0, 1, 7), until_waiting)
    })
    .await
    .expect("the node returns on the second capped retry");
    let ready = record(ctx).await;
    assert_eq!(ready.installation, GroupMembershipState::Ready);
    assert_eq!(ready.members, installing.members);
    assert_eq!(ready.epoch, installing.epoch);
    let group = target.store.get_group(1).unwrap();
    let local = group.local_replica();
    assert!(local.voting && local.id == id.unwrap());
    let times = arrivals.lock().unwrap();
    assert_eq!(times.len(), delays_ms.len() + 1);
    assert!(times.iter().all(|(_, epoch)| *epoch == ready.epoch));
    for (pair, expected_ms) in times.windows(2).zip(delays_ms) {
        let elapsed = pair[1].0 - pair[0].0;
        eprintln!("expected {expected_ms} ms, observed {} ms", elapsed.as_millis());
        let lower = Duration::from_millis(expected_ms);
        assert!(
            elapsed >= lower && elapsed < lower + Duration::from_secs(5),
            "{elapsed:?}"
        );
    }
}
