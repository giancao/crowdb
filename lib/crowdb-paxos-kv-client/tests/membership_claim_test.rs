// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_paxos_kv_client::{
    membership_ops::{executor, MembershipContext, NodeDirectory},
    ClientConfig, PaxosKvClient,
};
use crowdb_protocol::{
    fb::FBMsgType,
    kv_client_fb::{FBKvGetRequest, FBKvResponse, FBKvResponseArgs, FBKvSetRequest},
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

#[derive(Debug, PartialEq)]
enum Call {
    Read(String),
    Write(GroupOperationState, u64),
}

fn reply(req: ServerRequest, revision: u64, value: &[u8]) {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let value = builder.create_vector(value);
    let result = FBKvResponse::create(
        &mut builder,
        &FBKvResponseArgs {
            id: req.request_id,
            version: 1,
            ok: true,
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
        "id": 7, "store_id": 0, "group_id": 1, "kind": {"add_replica":{"node_id":7}},
        "state": "submitted", "submitted_unix_ms": 1, "updated_unix_ms": 1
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
