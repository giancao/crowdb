// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_paxos_kv_client::{
    membership_ops::{executor, MembershipContext, NodeDirectory},
    ClientConfig, Error, GroupOperationClient, PaxosKvClient,
};
use crowdb_protocol::{
    fb::FBMsgType,
    kv_client_fb::{FBKvClientRetCode, FBKvGetRequest, FBKvResponse, FBKvResponseArgs, FBKvSetRequest},
    kv_membership::{GroupOperation, GroupOperationState},
};
use crowdb_rpc_ffi::{Buffer, RpcServer, ServerRequest};
use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

const OPERATION: &str = "/kv/operation/0/1";
const MEMBERS: &str = "/kv/members/0/1";
const GROUP: &str = "/kv/group/0/1";
const PREVIOUS_SUBMISSION: &str = "cbc446da-e5e0-438f-9655-41b6f59c1908";

#[derive(Debug, PartialEq)]
enum Call {
    Read(String),
    Write(GroupOperationState, u64),
}

fn reply(req: ServerRequest, revision: u64, value: &[u8]) {
    reply_with_code(req, revision, value, FBKvClientRetCode::Success);
}

fn reply_with_code(req: ServerRequest, revision: u64, value: &[u8], code: FBKvClientRetCode) {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let value = builder.create_vector(value);
    let result = FBKvResponse::create(
        &mut builder,
        &FBKvResponseArgs {
            id: req.request_id,
            version: 1,
            ok: code == FBKvClientRetCode::Success,
            ret_code: code,
            revision,
            value: Some(value),
            ..Default::default()
        },
    );
    builder.finish(result, None);
    req.reply(
        Buffer::from_bytes(builder.finished_data()),
        None,
        FBMsgType::EKvResponse.0.try_into().unwrap(),
    )
    .unwrap();
}

#[tokio::test]
async fn only_a_later_claim_revision_starts_the_work() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let acknowledged = Arc::new(AtomicU64::new(0));
    let server = Arc::new(RpcServer::new(None));
    let reads = calls.clone();
    let submitted = serde_json::to_vec(&serde_json::json!({
        "submission_id": PREVIOUS_SUBMISSION, "unconfirmed_replicas": [],
        "id": 7, "store_id": 0, "group_id": 1, "kind": {"add_replica":{"node_id":7}},
        "state": "submitted", "executor": 0, "waiting": "", "cancel_requested": false, "submitted_unix_ms": 1, "updated_unix_ms": 1
    }))
    .unwrap();
    server.register_owned_handler(FBMsgType::EKvGetRequest.0.try_into().unwrap(), move |req| {
        let get = flatbuffers::root::<FBKvGetRequest>(req.control()).unwrap();
        let key = std::str::from_utf8(get.key().unwrap().bytes()).unwrap();
        reads.lock().unwrap().push(Call::Read(key.to_owned()));
        // End the positive control at its first membership read: the executor
        // records the decode error, so we can inspect every RPC in that pass.
        let value = if key == OPERATION {
            submitted.as_slice()
        } else {
            b"{}"
        };
        reply(req, 100, value);
    });
    let writes = calls.clone();
    let ack = acknowledged.clone();
    server.register_owned_handler(FBMsgType::EKvSetRequest.0.try_into().unwrap(), move |req| {
        let set = flatbuffers::root::<FBKvSetRequest>(req.control()).unwrap();
        let row: GroupOperation = serde_json::from_slice(set.value().unwrap().bytes()).unwrap();
        let expected = set.precondition().unwrap().expected_revision();
        writes.lock().unwrap().push(Call::Write(row.state, expected));
        let revision = if row.state == GroupOperationState::Running {
            ack.load(Ordering::SeqCst)
        } else {
            expected + 1
        };
        reply(req, revision, &[]);
    });
    server.listen("127.0.0.1", 0).unwrap();
    server.start();
    let endpoint = format!("127.0.0.1:{}", server.port());
    let kv = Arc::new(PaxosKvClient::new(ClientConfig::new(vec![endpoint.clone()])));
    kv.seed_leader(0, 0, endpoint);
    let target = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", target.local_addr().unwrap());
    let ctx = MembershipContext::new(kv, NodeDirectory::Fixed(vec![(7, url)]));
    let leads: executor::LeaderProbe = Arc::new(|| true);
    for revision in [98, 100, 103] {
        acknowledged.store(revision, Ordering::SeqCst);
        tokio::time::timeout(Duration::from_secs(5), executor::execute(&ctx, &leads, 0, 1))
            .await
            .unwrap();
        let mut expected = vec![
            Call::Read(OPERATION.into()),
            Call::Write(GroupOperationState::Running, 100),
        ];
        if revision > 100 {
            expected.extend([
                Call::Read(MEMBERS.into()),
                Call::Write(GroupOperationState::Failed, revision),
            ]);
        }
        assert_eq!(std::mem::take(&mut *calls.lock().unwrap()), expected);
    }
    assert!(tokio::time::timeout(Duration::from_millis(10), target.accept())
        .await
        .is_err());
    server.stop();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ConcurrentChange {
    Progress,
    ReplacedOperation,
    RecreatedGroup,
    Installing,
    Cancelled,
}

fn cancellation_read(key: &str, change: ConcurrentChange, writes: usize) -> (u64, serde_json::Value) {
    use ConcurrentChange::{Cancelled, Installing, Progress, RecreatedGroup, ReplacedOperation};
    let changed = writes >= if change == Progress { 2 } else { 1 };
    let installing = changed && change == Installing;
    let cancelled = changed && change == Cancelled;
    match key {
        OPERATION => (
            if changed { 101 } else { 100 },
            serde_json::json!({
                "submission_id": PREVIOUS_SUBMISSION, "unconfirmed_replicas": [],
                "id": if changed && change == ReplacedOperation { 8 } else { 7 },
                "store_id": 0, "group_id": 1, "kind": {"add_replica": {"node_id": 7}},
                "state": if cancelled { "cancelled" } else { "running" },
                "waiting": if changed { "replica is catching up" } else { "" },
                "cancel_requested": cancelled, "executor": 0,
                "submitted_unix_ms": 1, "updated_unix_ms": 1,
            }),
        ),
        MEMBERS => (
            if installing { 102 } else { 90 },
            serde_json::json!({
                "store_id": 0, "group_id": 1, "epoch": if installing { 2 } else { 1 },
                "members": [], "boundary_slot": null,
                "installation": if installing {
                    serde_json::json!({"state": "installing", "previous_members": []})
                } else {
                    serde_json::json!({"state": "ready"})
                },
            }),
        ),
        GROUP => (
            if changed && change == RecreatedGroup {
                98
            } else {
                50
            },
            serde_json::json!({"store_id": 0, "group_id": 1}),
        ),
        _ => unreachable!("unexpected read of {key}"),
    }
}

#[tokio::test]
async fn cancellation_retries_only_while_the_original_operation_can_be_cancelled() {
    use ConcurrentChange::{Cancelled, Installing, Progress, RecreatedGroup, ReplacedOperation};
    for change in [Progress, ReplacedOperation, RecreatedGroup, Installing, Cancelled] {
        let server = Arc::new(RpcServer::new(None));
        let writes = Arc::new(Mutex::new(Vec::new()));
        let reads = Arc::clone(&writes);
        server.register_owned_handler(FBMsgType::EKvGetRequest.0.try_into().unwrap(), move |req| {
            let get = flatbuffers::root::<FBKvGetRequest>(req.control()).unwrap();
            let key = std::str::from_utf8(get.key().unwrap().bytes()).unwrap();
            let (revision, value) = cancellation_read(key, change, reads.lock().unwrap().len());
            reply(req, revision, &serde_json::to_vec(&value).unwrap());
        });
        let recorded = Arc::clone(&writes);
        server.register_owned_handler(FBMsgType::EKvSetRequest.0.try_into().unwrap(), move |req| {
            let set = flatbuffers::root::<FBKvSetRequest>(req.control()).unwrap();
            let row: GroupOperation = serde_json::from_slice(set.value().unwrap().bytes()).unwrap();
            let expected = set.precondition().unwrap().expected_revision();
            let mut recorded = recorded.lock().unwrap();
            let (code, revision) = match (recorded.len(), change) {
                (0, Cancelled) => (FBKvClientRetCode::OutcomeUnknown, 0),
                (0, _) => (FBKvClientRetCode::CasBusy, 0),
                (1, Progress) => (FBKvClientRetCode::CasFailed, 101),
                _ => (FBKvClientRetCode::Success, expected + 1),
            };
            recorded.push((expected, row));
            reply_with_code(req, revision, &[], code);
        });
        server.listen("127.0.0.1", 0).unwrap();
        server.start();
        let endpoint = format!("127.0.0.1:{}", server.port());
        let kv = Arc::new(PaxosKvClient::new(ClientConfig::new(vec![endpoint.clone()])));
        kv.seed_leader(0, 0, endpoint);
        let operations = GroupOperationClient::from_shared(kv);
        let result = tokio::time::timeout(Duration::from_secs(5), operations.cancel(0, 1))
            .await
            .unwrap();
        server.stop();
        let writes = writes.lock().unwrap();
        assert_eq!(writes[0].0, 100, "{change:?}");
        assert!(writes.iter().all(|(_, row)| row.id == 7 && row.cancel_requested));
        match change {
            Progress => {
                let accepted = result.unwrap();
                assert_eq!(
                    writes.iter().map(|(revision, _)| *revision).collect::<Vec<_>>(),
                    [100, 100, 101]
                );
                assert_eq!(accepted.record().waiting, "replica is catching up");
            }
            Cancelled => {
                assert_eq!(result.unwrap().record().state, GroupOperationState::Cancelled);
                assert_eq!(writes.len(), 1);
            }
            ReplacedOperation | RecreatedGroup | Installing => {
                assert!(
                    matches!(result, Err(Error::OperationConflict { .. })),
                    "{change:?}: {result:?}"
                );
                assert_eq!(writes.len(), 1, "{change:?}");
            }
        }
    }
}

#[tokio::test]
async fn superseding_an_install_confirms_only_its_own_submission_after_a_lost_reply() {
    use crowdb_protocol::kv_membership::GroupOperationKind;
    for (competing, deleting, unavailable) in [
        (false, false, 0),
        (false, false, 1),
        (true, false, 1),
        (false, true, 0),
        (false, false, 2),
    ] {
        let written = Arc::new(Mutex::new(None::<serde_json::Value>));
        let server = Arc::new(RpcServer::new(None));
        let reads = Arc::clone(&written);
        let calls = Arc::new(AtomicU64::new(0));
        let confirmations = calls.clone();
        server.register_owned_handler(FBMsgType::EKvGetRequest.0.try_into().unwrap(), move |req| {
            let get = flatbuffers::root::<FBKvGetRequest>(req.control()).unwrap();
            let key = std::str::from_utf8(get.key().unwrap().bytes()).unwrap();
            let (revision, mut row) = cancellation_read(key, ConcurrentChange::Installing, 1);
            if key == MEMBERS {
                let first = serde_json::json!({"replica_id": 1, "node_id": 1, "endpoint": "127.0.0.1:7001", "voting": true});
                let joining = serde_json::json!({"replica_id": 3, "node_id": 7, "endpoint": "127.0.0.7:7001", "voting": true});
                row["members"] = serde_json::json!([first, joining]);
                row["installation"]["previous_members"] = serde_json::json!([first]);
            }
            if key == OPERATION {
                if let Some(submitted) = reads.lock().unwrap().as_ref() {
                    if confirmations.fetch_add(1, Ordering::Relaxed) < unavailable {
                        reply_with_code(req, 0, &[], FBKvClientRetCode::Unavailable);
                        return;
                    }
                    row = submitted.clone();
                    // The executor claimed the removal before the submitter's read.
                    row["state"] = "running".into();
                    row["executor"] = 42.into();
                    if deleting {
                        row = serde_json::json!({"deleting_replicas": [[7, 3]], "confirmed": []});
                    } else if competing {
                        row["submission_id"] = PREVIOUS_SUBMISSION.into();
                    }
                    reply(req, 105, &serde_json::to_vec(&row).unwrap());
                    return;
                }
            }
            reply(req, revision, &serde_json::to_vec(&row).unwrap());
        });
        let writes = Arc::clone(&written);
        server.register_owned_handler(FBMsgType::EKvSetRequest.0.try_into().unwrap(), move |req| {
            let set = flatbuffers::root::<FBKvSetRequest>(req.control()).unwrap();
            assert_eq!(set.precondition().unwrap().expected_revision(), 101);
            let row = serde_json::from_slice(set.value().unwrap().bytes()).unwrap();
            assert!(
                writes.lock().unwrap().replace(row).is_none(),
                "submission repeated its write"
            );
            reply_with_code(req, 0, &[], FBKvClientRetCode::OutcomeUnknown);
        });
        server.listen("127.0.0.1", 0).unwrap();
        server.start();
        let endpoint = format!("127.0.0.1:{}", server.port());
        let mut config = ClientConfig::new(vec![endpoint.clone()]);
        config.retry.max_retries = 1;
        config.retry.backoff_base = Duration::from_millis(1);
        let kv = Arc::new(PaxosKvClient::new(config));
        kv.seed_leader(0, 0, endpoint);
        let operations = GroupOperationClient::from_shared(kv);
        let kind = GroupOperationKind::RemoveReplica {
            replica_id: 3,
            unreachable: true,
        };
        let result = operations.supersede(0, 1, kind).await;
        server.stop();
        assert_eq!(calls.load(Ordering::Relaxed), (unavailable + 1).min(2));
        if competing || deleting || unavailable == 2 {
            assert!(matches!(result, Err(Error::OutcomeUnknown)), "{result:?}");
        } else {
            let saved = result.unwrap();
            assert_eq!(
                (saved.record().id, saved.record().kind, saved.record().executor),
                (8, kind, 42)
            );
            assert_eq!(saved.revision(), 105);
        }
    }
}
