// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::web_voters::{replicas, setup};
use crate::common::management::request;
use crowdb_console_shared::clients::http::ServerClient;
use reqwest::{Client, Method};
use serde_json::{json, Value};
use std::time::{Duration, Instant};

async fn leader(http: &Client, base: &str) -> u64 {
    let deadline = Instant::now() + super::web_voters::ELECTION;
    while Instant::now() < deadline {
        let group = request(
            http,
            base,
            Method::GET,
            "/api/stores/7/groups/70",
            Value::Null,
            200,
        )
        .await;
        if let Some(id) = group["replicas"]
            .as_array()
            .unwrap()
            .iter()
            .find(|replica| replica["role"] == "leader")
            .and_then(|replica| replica["replica_id"].as_u64())
        {
            return id;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("group should have a leader before deletion");
}

async fn surviving_leader(server: &ServerClient, id: u64) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let topology = server.topology().await.unwrap();
        let group = topology
            .iter()
            .find(|store| store.store_id == 7)
            .and_then(|store| store.groups.iter().find(|group| group.group_id == 70))
            .unwrap();
        assert_eq!(group.local_replica_id, id);
        if group.local_replica.role == "leader" {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "surviving role: {}",
            group.local_replica.role
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn assert_authoritative_voters(ips: &[String]) {
    let context = crowdb_console_shared::ops::OpContext::new(
        format!("{}:7001", ips[0]),
        ips.iter().map(|ip| format!("http://{ip}:7000")).collect(),
        crowdb_console_shared::ConsoleConfig::default(),
    );
    let authoritative = context.sysmd().list_replicas_in_group(7, 70).await.unwrap();
    assert_eq!(authoritative.len(), 2);
    assert!(
        authoritative.iter().all(|replica| replica.voting),
        "{authoritative:?}"
    );
    let membership = context.membership().read(7, 70).await.unwrap().unwrap();
    let artifacts = std::path::PathBuf::from(std::env::var("CROWDB_E2E_ARTIFACTS").unwrap());
    let mounts: Value =
        serde_json::from_slice(&std::fs::read(artifacts.join("mounts.json")).unwrap()).unwrap();
    for (index, data) in mounts["host_data"].as_array().unwrap()[..ips.len()]
        .iter()
        .enumerate()
    {
        let path =
            super::web_voters::kv_root(data.as_str().unwrap(), index + 1).join("conf/node-config.json");
        let config: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let store = config["stores"]
            .as_array()
            .unwrap()
            .iter()
            .find(|store| store["store_id"] == 7)
            .unwrap();
        let group = store["groups"]
            .as_array()
            .unwrap()
            .iter()
            .find(|group| group["group_id"] == 70)
            .unwrap();
        assert_eq!(group["membership_epoch"], membership.record().epoch);
    }
}

#[tokio::test]
#[ignore = "requires two owned release KV nodes"]
async fn replica_add_remove_wires_peers_bidirectionally() {
    let (http, base, ips) = setup(2);
    single_replica_group(&http, &base).await;
    let initial = replicas(&http, &base).await;
    assert_eq!(initial.as_array().unwrap().len(), 1);
    assert_eq!(initial[0]["replica_id"], 1);
    assert_eq!(initial[0]["node_id"], 1);
    let path = "/api/stores/7/groups/70/replicas";
    // The id of a new replica comes from Group 0: a request that names one
    // is refused, not given another id.
    let named = json!({"node_id":2,"replica_id":9});
    request(&http, &base, Method::POST, path, named, 422).await;
    assert_eq!(replicas(&http, &base).await.as_array().unwrap().len(), 1);
    change_done(&http, &base, path, json!({"node_id":2})).await;
    let list = replicas(&http, &base).await;
    assert_eq!(list.as_array().unwrap().len(), 2);
    assert_authoritative_voters(&ips).await;
    for node in [1, 2] {
        assert!(list
            .as_array()
            .unwrap()
            .iter()
            .any(|replica| replica["node_id"] == node));
    }
    let servers: Vec<_> = ips
        .iter()
        .map(|ip| ServerClient::new(format!("http://{ip}:7000")).unwrap())
        .collect();
    for (index, remote) in [(0, 2), (1, 1)] {
        let remotes = servers[index].list_remote_replicas(7, 70).await.unwrap();
        assert!(
            remotes.iter().any(|replica| replica.replica_id == remote),
            "{remotes:?}"
        );
    }
    let detail = request(&http, &base, Method::GET, &format!("{path}/2"), Value::Null, 200).await;
    assert_eq!(detail["replica_id"], 2);
    assert_eq!(detail["node_id"], 2);
    assert!(
        matches!(detail["role"].as_str(), Some("leader" | "follower")),
        "{detail}"
    );
    let removed = leader(&http, &base).await;
    request(
        &http,
        &base,
        Method::DELETE,
        &format!("{path}/999"),
        Value::Null,
        404,
    )
    .await;
    request(
        &http,
        &base,
        Method::DELETE,
        &format!("{path}/{removed}"),
        Value::Null,
        204,
    )
    .await;
    let remaining = replicas(&http, &base).await;
    assert_eq!(remaining.as_array().unwrap().len(), 1);
    let id = remaining[0]["replica_id"].as_u64().unwrap();
    let node = remaining[0]["node_id"].as_u64().unwrap();
    let server = &servers[usize::try_from(node - 1).unwrap()];
    let remotes = server.list_remote_replicas(7, 70).await.unwrap();
    assert!(
        !remotes.iter().any(|replica| replica.replica_id == removed),
        "{remotes:?}"
    );
    surviving_leader(server, id).await;
}

async fn group_view(http: &Client, base: &str) -> Value {
    group_view_of(http, base, 70).await
}

async fn group_view_of(http: &Client, base: &str, group: u64) -> Value {
    let path = format!("/api/stores/7/groups/{group}");
    request(http, base, Method::GET, &path, Value::Null, 200).await
}

fn replica(group: &Value, id: u64) -> Option<&Value> {
    group["replicas"]
        .as_array()
        .unwrap()
        .iter()
        .find(|replica| replica["replica_id"] == id)
}

/// Poll the view of group 70 until `done` accepts it.
async fn group_until(http: &Client, base: &str, what: &str, done: impl Fn(&Value) -> bool) -> Value {
    group_until_of(http, base, 70, what, done).await
}

/// Poll the view of `group` until `done` accepts it.
async fn group_until_of(
    http: &Client,
    base: &str,
    group: u64,
    what: &str,
    done: impl Fn(&Value) -> bool,
) -> Value {
    let deadline = Instant::now() + Duration::from_secs(40);
    loop {
        let group = group_view_of(http, base, group).await;
        if done(&group) {
            return group;
        }
        assert!(Instant::now() < deadline, "{what}: {group}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Submit a membership change of group 70 and wait until the group view
/// reports that operation as succeeded. The request returns once the change
/// has passed its checks and is recorded in Group 0; the reply names the
/// operation. Returns the reply with the replica the operation added: its
/// id is taken when the leader of Group 0 begins the operation.
async fn change_done(http: &Client, base: &str, path: &str, body: Value) -> Value {
    change_done_of(http, base, 70, path, body).await
}

/// As [`change_done`], for a change of `group`.
async fn change_done_of(http: &Client, base: &str, group: u64, path: &str, body: Value) -> Value {
    let mut started = request(http, base, Method::POST, path, body, 202).await;
    let operation = started["operation_id"]
        .as_u64()
        .expect("the reply names the operation");
    assert!(started.get("replica_id").is_none(), "{started}");
    let done = group_until_of(http, base, group, "the membership change is done", |group| {
        let change = &group["change"];
        assert_eq!(change["id"], operation, "{group}");
        assert!(
            !["failed", "stopped", "cancelled"].contains(&change["state"].as_str().unwrap()),
            "{group}"
        );
        change["state"] == "succeeded"
    })
    .await;
    assert_eq!(done["change"]["step"], "done", "{done}");
    started["replica_id"] = done["change"]["replica_id"].clone();
    started
}

/// A put that waits out a leader change.
pub(super) async fn put(kv: &crowdb_paxos_kv_client::PaxosKvClient, key: &[u8], value: &[u8]) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match kv.put(7, 70, key, value, None).await {
            Ok(_) => return,
            Err(error) => assert!(Instant::now() < deadline, "put: {error}"),
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Store 7 with group 70 on three nodes, eight keys written.
async fn three_replicas_with_data() -> (Client, String, Vec<String>, crowdb_paxos_kv_client::PaxosKvClient) {
    use crowdb_paxos_kv_client::{ClientConfig, PaxosKvClient};
    let (http, base, ips) = setup(3);
    single_replica_group(&http, &base).await;
    let path = "/api/stores/7/groups/70/replicas";
    for node in [2, 3] {
        change_done(&http, &base, path, json!({"node_id":node})).await;
    }
    let kv = PaxosKvClient::new(ClientConfig::new(
        ips.iter().map(|ip| format!("http://{ip}:7000")).collect(),
    ));
    for index in 0..8 {
        put(&kv, format!("before-{index}").as_bytes(), b"value").await;
    }
    group_until(&http, &base, "three running replicas", |group| {
        group["state"] == "healthy"
    })
    .await;
    (http, base, ips, kv)
}

/// Write values large enough that the journal a member holds after them is
/// no more than twice the Tree, then persist the Tree of the replica on
/// node 2: the node then holds a Tree a replacing replica can start from.
/// Returns the slot that Tree covers.
async fn node_two_holds_a_tree_worth_keeping(
    kv: &crowdb_paxos_kv_client::PaxosKvClient,
    ips: &[String],
) -> u64 {
    let value = vec![b'v'; 16 * 1024];
    for index in 0..64 {
        put(kv, format!("large-{index}").as_bytes(), &value).await;
    }
    let servers: Vec<_> = ips
        .iter()
        .map(|ip| ServerClient::new(format!("http://{ip}:7000")).unwrap())
        .collect();
    let applied = |group: &crowdb_protocol::mgmt::GroupStatus| {
        group.read_state.expect("applied slot").contiguous_applied
    };
    let mut written = 0;
    for server in &servers {
        written = written.max(applied(&group_on(server).await.1));
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    while applied(&group_on(&servers[1]).await.1) < written {
        assert!(Instant::now() < deadline, "node 2 has not applied slot {written}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let covered = servers[1]
        .flush(7, 70, true)
        .await
        .unwrap()
        .expect("the persistent round ends");
    assert!(covered >= written, "the Tree covers {covered}, written {written}");
    covered
}

/// What the kv-server of node 2 has logged, over all its starts.
fn node_two_log() -> String {
    let artifacts = std::path::PathBuf::from(std::env::var("CROWDB_E2E_ARTIFACTS").unwrap());
    let mounts: Value =
        serde_json::from_slice(&std::fs::read(artifacts.join("mounts.json")).unwrap()).unwrap();
    let logs = std::path::PathBuf::from(mounts["host_data"][1].as_str().unwrap()).join("log/kv");
    let mut text = String::new();
    for entry in std::fs::read_dir(&logs).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        // The server's own log is named by its start time; the Tree, RPC
        // and metrics logs carry a word before it.
        let own = name
            .strip_prefix("crowdb-paxos-kv-server-")
            .is_some_and(|rest| rest.starts_with(|first: char| first.is_ascii_digit()));
        if own {
            text.push_str(&String::from_utf8_lossy(&std::fs::read(&path).unwrap()));
        }
    }
    text
}

/// Replica `id` on node 2 started from the Tree the node held at slot
/// `covered`: its join imported no snapshot.
async fn assert_started_from_the_local_tree(id: u64, covered: u64) {
    let started = format!("replica={id} coverage={covered}");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let log = node_two_log();
        let from_tree = log
            .lines()
            .any(|line| line.contains("joining from the local Tree") && line.contains(&started));
        if from_tree {
            assert!(
                !log.contains("a snapshot is imported"),
                "node 2 discarded its Tree"
            );
            return;
        }
        assert!(
            Instant::now() < deadline,
            "node 2 did not log that replica {id} started from its Tree at slot {covered}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Whether the replica on `server` holds `key` in its own Tree once it has
/// applied `through`.
async fn node_holds(server: &ServerClient, key: &str, through: u64) -> bool {
    let (endpoint, _) = group_on(server).await;
    let response = crowdb_paxos_kv_client::PaxosKvRpcTransport::new()
        .send_get(
            &format!("http://{endpoint}"),
            key.as_bytes(),
            9200,
            9200,
            70,
            crowdb_paxos_kv::rpc::ReadMode::MinSlot,
            through,
        )
        .await
        .unwrap();
    assert!(response.ok, "read {key}: {}", response.error);
    !response.not_found
}

/// The node of `id` restarts with one record of group 70's journal damaged,
/// and the console reports the replica as damaged. Replica `id` is on node `id`.
async fn damage_replica(http: &Client, base: &str, id: u64) {
    crate::common::control::request(json!({
        "action": "damage-journal", "node": id - 1, "store": 7, "group": 70,
    }))
    .await;
    group_until(http, base, "the replica is reported damaged", |group| {
        replica(group, id).is_some_and(|replica| replica["state"] == "damaged")
    })
    .await;
}

/// A console removes a damaged replica and stops before it adds the
/// replacement: the group has two members and the node still reports the
/// replica as damaged. Add Replica on that node finishes the replacement.
/// The lost replica had the highest id, so the next free one is its own;
/// the new replica does not get it.
#[tokio::test]
#[ignore = "requires three owned release KV nodes"]
async fn add_replica_finishes_a_replacement_stopped_after_its_first_step() {
    let (http, base, ips, kv) = three_replicas_with_data().await;
    let path = "/api/stores/7/groups/70/replicas";
    damage_replica(&http, &base, 3).await;

    let console = crowdb_console_shared::ops::OpContext::new(
        format!("{}:7001", ips[0]),
        ips.iter().map(|ip| format!("http://{ip}:7000")).collect(),
        crowdb_console_shared::ConsoleConfig::default(),
    );
    let detached = crowdb_console_shared::ops::kv_logical::detach_damaged_replica(&console, 7, 70, 3)
        .await
        .unwrap();
    assert_eq!(detached.node_id, 3);
    drop(console);

    let members = replicas(&http, &base).await;
    let ids: Vec<u64> = members
        .as_array()
        .unwrap()
        .iter()
        .map(|replica| replica["replica_id"].as_u64().unwrap())
        .collect();
    assert_eq!(ids.len(), 2, "{members}");
    assert!(ids.contains(&1) && ids.contains(&2), "{members}");
    let third = ServerClient::new(format!("http://{}:7000", ips[2])).unwrap();
    let topology = third.topology().await.unwrap();
    let store = topology.iter().find(|store| store.store_id == 7).unwrap();
    assert_eq!(
        store
            .damaged_groups
            .iter()
            .map(|group| (group.group_id, group.replica_id))
            .collect::<Vec<_>>(),
        [(70, 3)]
    );
    put(&kv, b"between-the-steps", b"value").await;

    // Group 0 gives the id: the lost replica's id is not given out again.
    let added = change_done(&http, &base, path, json!({"node_id":3})).await;
    assert_eq!(added["replica_id"], 4);
    let group = group_until(&http, &base, "the replacement runs", |group| {
        group["state"] == "healthy" && replica(group, 4).is_some_and(|replica| replica["state"] == "running")
    })
    .await;
    assert!(replica(&group, 3).is_none());
    let topology = third.topology().await.unwrap();
    let store = topology.iter().find(|store| store.store_id == 7).unwrap();
    assert!(store.damaged_groups.is_empty());
    let local = store.groups.iter().find(|group| group.group_id == 70).unwrap();
    assert_eq!(local.local_replica_id, 4);
    put(&kv, b"after-the-replacement", b"value").await;

    let artifacts = std::path::PathBuf::from(std::env::var("CROWDB_E2E_ARTIFACTS").unwrap());
    let mounts: Value =
        serde_json::from_slice(&std::fs::read(artifacts.join("mounts.json")).unwrap()).unwrap();
    let journals =
        super::web_voters::kv_root(mounts["host_data"][2].as_str().unwrap(), 3).join("waldata/store7");
    let names: Vec<String> = std::fs::read_dir(&journals)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        names.iter().any(|name| name.starts_with("group70.damaged-r3-")),
        "{names:?}"
    );
}

/// The operator deletes the damaged replica instead of replacing it: the
/// group goes on with two replicas and node 2 keeps the journal renamed.
/// A replica added to node 2 afterwards joins as a new member.
#[tokio::test]
#[ignore = "requires three owned release KV nodes"]
async fn damaged_replica_is_deleted_and_a_replica_added_back() {
    let (http, base, ips, kv) = three_replicas_with_data().await;
    let path = "/api/stores/7/groups/70/replicas";
    damage_replica(&http, &base, 2).await;

    request(
        &http,
        &base,
        Method::DELETE,
        &format!("{path}/2"),
        Value::Null,
        204,
    )
    .await;
    let members = replicas(&http, &base).await;
    assert_eq!(members.as_array().unwrap().len(), 2);
    let second = ServerClient::new(format!("http://{}:7000", ips[1])).unwrap();
    let topology = second.topology().await.unwrap();
    let store = topology.iter().find(|store| store.store_id == 7).unwrap();
    assert!(store.damaged_groups.is_empty());
    assert!(store.groups.iter().all(|group| group.group_id != 70));
    put(&kv, b"with-two-replicas", b"value").await;

    // Without an id the new replica does not get the one that was lost.
    let added = change_done(&http, &base, path, json!({"node_id":2})).await;
    assert_eq!(added["replica_id"], 4);
    group_until(&http, &base, "three running replicas again", |group| {
        group["state"] == "healthy" && replica(group, 4).is_some_and(|replica| replica["state"] == "running")
    })
    .await;
    put(&kv, b"with-three-replicas", b"value").await;

    let artifacts = std::path::PathBuf::from(std::env::var("CROWDB_E2E_ARTIFACTS").unwrap());
    let mounts: Value =
        serde_json::from_slice(&std::fs::read(artifacts.join("mounts.json")).unwrap()).unwrap();
    let journals =
        super::web_voters::kv_root(mounts["host_data"][1].as_str().unwrap(), 2).join("waldata/store7");
    let names: Vec<String> = std::fs::read_dir(&journals)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        names.iter().any(|name| name.starts_with("group70.damaged-r2-")),
        "{names:?}"
    );
}

/// One replica of a three-replica group finds its journal damaged at
/// restart. Its node keeps serving its other group, the group stays
/// writable and the console shows the replica as damaged. The operator's
/// replacement removes it and adds a new replica on the same node. The new
/// replica starts from the Tree the node holds, although the group was
/// written to after the damage, and catches up; the damaged journal is
/// kept under another name.
#[tokio::test]
#[ignore = "requires three owned release KV nodes"]
#[allow(clippy::too_many_lines)]
async fn damaged_replica_is_reported_and_replaced() {
    use crowdb_paxos_kv_client::{GetOutcome, ReadMode};
    let (http, base, ips, kv) = three_replicas_with_data().await;
    let path = "/api/stores/7/groups/70/replicas";
    let covered = node_two_holds_a_tree_worth_keeping(&kv, &ips).await;
    // Node 2 restarts with one record of group 70's journal damaged.
    let damaged = crate::common::control::request(json!({
        "action": "damage-journal", "node": 1, "store": 7, "group": 70,
    }))
    .await;
    eprintln!("damaged replica: journal damaged in {}", damaged["segment"]);

    let group = group_until(&http, &base, "replica 2 is reported damaged", |group| {
        replica(group, 2).is_some_and(|replica| replica["state"] == "damaged")
            && [1, 3]
                .iter()
                .all(|id| replica(group, *id).is_some_and(|replica| replica["state"] == "running"))
    })
    .await;
    let lost = replica(&group, 2).unwrap();
    assert_eq!(lost["role"], "unknown");
    assert!(
        lost["damage"]["reason"]
            .as_str()
            .is_some_and(|reason| reason.starts_with("segment ") && reason.contains("invalid regions")),
        "{lost}"
    );
    assert!(lost["damage"]["detected_unix_ms"]
        .as_u64()
        .is_some_and(|ms| ms > 0));
    assert_eq!(group["state"], "degraded");

    // The node reports the group as damaged and still runs its other group.
    let second = ServerClient::new(format!("http://{}:7000", ips[1])).unwrap();
    let topology = second.topology().await.unwrap();
    let store = topology.iter().find(|store| store.store_id == 7).unwrap();
    assert!(store.groups.iter().all(|group| group.group_id != 70));
    assert_eq!(
        store
            .damaged_groups
            .iter()
            .map(|group| (group.group_id, group.replica_id))
            .collect::<Vec<_>>(),
        [(70, 2)]
    );
    let system = topology.iter().find(|store| store.store_id == 0).unwrap();
    assert!(system.groups.iter().any(|group| group.group_id == 0));
    assert!(system.damaged_groups.is_empty());

    // Two of three replicas run: the group stays writable.
    put(&kv, b"while-damaged", b"value").await;

    // A replica that is not damaged is not replaced.
    request(
        &http,
        &base,
        Method::POST,
        &format!("{path}/3/replace"),
        Value::Null,
        400,
    )
    .await;
    let replaced = change_done(&http, &base, &format!("{path}/2/replace"), Value::Null).await;
    assert_eq!(replaced["replaced_replica_id"], 2);
    assert_eq!(replaced["replica_id"], 4);
    // `while-damaged` was decided after the Tree's coverage: the replica
    // still starts from the Tree and gets that slot from its members.
    assert_started_from_the_local_tree(4, covered).await;

    let members = replicas(&http, &base).await;
    let mut ids: Vec<(u64, u64)> = members
        .as_array()
        .unwrap()
        .iter()
        .map(|replica| {
            (
                replica["replica_id"].as_u64().unwrap(),
                replica["node_id"].as_u64().unwrap(),
            )
        })
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, [(1, 1), (3, 3), (4, 2)]);
    let group = group_until(&http, &base, "the replacement runs", |group| {
        group["state"] == "healthy" && replica(group, 4).is_some_and(|replica| replica["state"] == "running")
    })
    .await;
    assert!(replica(&group, 2).is_none());

    // Node 2 runs the group as replica 4 and reports nothing damaged.
    let topology = second.topology().await.unwrap();
    let store = topology.iter().find(|store| store.store_id == 7).unwrap();
    assert!(store.damaged_groups.is_empty());
    let local = store.groups.iter().find(|group| group.group_id == 70).unwrap();
    assert_eq!(local.local_replica_id, 4);

    // The new replica holds what was written before and during the damage.
    put(&kv, b"after-replacement", b"value").await;
    let leader_applied = |topology: &[crowdb_console_shared::snapshot::StoreView]| {
        topology
            .iter()
            .find(|store| store.store_id == 7)
            .and_then(|store| store.groups.iter().find(|group| group.group_id == 70))
            .and_then(|group| group.read_state.as_ref())
            .map_or(0, |state| state.contiguous_applied)
    };
    let first = ServerClient::new(format!("http://{}:7000", ips[0])).unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    let reached = loop {
        let (reference, replacement) = (
            leader_applied(&first.topology().await.unwrap()),
            leader_applied(&second.topology().await.unwrap()),
        );
        if reference != 0 && replacement >= reference {
            break reference;
        }
        assert!(
            Instant::now() < deadline,
            "replacement applied {replacement}, node 1 applied {reference}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let keys = [
        "before-0",
        "before-7",
        "large-0",
        "large-63",
        "while-damaged",
        "after-replacement",
    ];
    for key in keys {
        let found = kv
            .get(7, 70, key.as_bytes(), ReadMode::Linearizable, None)
            .await
            .unwrap();
        assert!(matches!(found, GetOutcome::Found { .. }), "{key}");
        // The new replica serves it from its own Tree: what the Tree held
        // before the damage, and what the group decided during and after.
        assert!(node_holds(&second, key, reached).await, "node 2 lost {key}");
    }

    // The damaged journal is kept on the node under another name.
    let artifacts = std::path::PathBuf::from(std::env::var("CROWDB_E2E_ARTIFACTS").unwrap());
    let mounts: Value =
        serde_json::from_slice(&std::fs::read(artifacts.join("mounts.json")).unwrap()).unwrap();
    let journals =
        super::web_voters::kv_root(mounts["host_data"][1].as_str().unwrap(), 2).join("waldata/store7");
    let names: Vec<String> = std::fs::read_dir(&journals)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        names.iter().any(|name| name.starts_with("group70.damaged-r2-")),
        "{names:?}"
    );
    assert!(names.iter().any(|name| name == "group70"), "{names:?}");
}

/// Store 7 with group 70, whose only replica is replica 1 on node 1.
async fn single_replica_group(http: &Client, base: &str) {
    request(
        http,
        base,
        Method::POST,
        "/api/stores",
        json!({"store_id":7,"nodes":[1]}),
        201,
    )
    .await;
    request(
        http,
        base,
        Method::POST,
        "/api/stores/7/groups",
        json!({"group_id":70,"replica_id":1,"nodes":[1]}),
        201,
    )
    .await;
}

/// The RPC endpoint of store 7 on a node, and the node's own status of group 70.
pub(super) async fn group_on(server: &ServerClient) -> (String, crowdb_protocol::mgmt::GroupStatus) {
    let topology = server.topology().await.unwrap();
    let store = topology
        .into_iter()
        .find(|store| store.store_id == 7)
        .expect("store 7");
    let endpoint = store.listen_addr.clone().expect("store 7 listens");
    let group = store
        .groups
        .into_iter()
        .find(|group| group.group_id == 70)
        .expect("group 70");
    (endpoint, group)
}

/// All three replicas vote in one membership epoch, each applies what the
/// furthest one has, and each serves keys `during-0` to `during-<written>`
/// from its own Tree.
pub(super) async fn assert_each_replica_holds(ips: &[String], written: u64) {
    let servers: Vec<_> = ips
        .iter()
        .map(|ip| ServerClient::new(format!("http://{ip}:7000")).unwrap())
        .collect();
    let mut epochs = Vec::new();
    let mut required = 0;
    for (index, server) in servers.iter().enumerate() {
        let (_, group) = group_on(server).await;
        assert!(
            group.local_replica.voting,
            "replica on node {} does not vote",
            index + 1
        );
        epochs.push(group.membership_epoch);
        required = required.max(group.read_state.expect("applied slot").contiguous_applied);
    }
    assert!(epochs.iter().all(|epoch| *epoch == epochs[0]), "{epochs:?}");

    let transport = crowdb_paxos_kv_client::PaxosKvRpcTransport::new();
    for (index, server) in servers.iter().enumerate() {
        let deadline = Instant::now() + Duration::from_secs(30);
        let endpoint = loop {
            let (endpoint, group) = group_on(server).await;
            let applied = group.read_state.expect("applied slot").contiguous_applied;
            if applied >= required {
                break endpoint;
            }
            assert!(
                Instant::now() < deadline,
                "node {} applied {applied}, the group reached {required}",
                index + 1
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        for key in 0..written {
            let response = transport
                .send_get(
                    &format!("http://{endpoint}"),
                    format!("during-{key}").as_bytes(),
                    9300 + key,
                    9300 + key,
                    70,
                    crowdb_paxos_kv::rpc::ReadMode::MinSlot,
                    required,
                )
                .await
                .unwrap();
            assert!(
                response.ok,
                "node {} read during-{key}: {}",
                index + 1,
                response.error
            );
            assert!(!response.not_found, "node {} lost during-{key}", index + 1);
            assert_eq!(response.value.as_ref(), key.to_string().as_bytes());
        }
    }
}

/// Add Replica completes while the group is written to. The replicas that
/// join catch up in the members' epoch and become voters, the group goes on
/// acknowledging writes during each addition, and afterwards every
/// acknowledged write is in the Tree of each of the three replicas.
#[tokio::test]
#[ignore = "requires three owned release KV nodes"]
async fn add_replica_completes_while_the_group_is_written() {
    use crowdb_paxos_kv_client::{ClientConfig, PaxosKvClient};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;

    let (http, base, ips) = setup(3);
    single_replica_group(&http, &base).await;

    // One writer for the whole of both additions. Key `during-<n>` holds
    // `<n>`; `acknowledged` counts the puts that returned.
    let kv = Arc::new(PaxosKvClient::new(ClientConfig::new(
        ips.iter().map(|ip| format!("http://{ip}:7000")).collect(),
    )));
    let stop = Arc::new(AtomicBool::new(false));
    let acknowledged = Arc::new(AtomicU64::new(0));
    let writer = tokio::spawn({
        let (kv, stop, acknowledged) = (kv.clone(), stop.clone(), acknowledged.clone());
        async move {
            while !stop.load(Ordering::Acquire) {
                let index = acknowledged.load(Ordering::Acquire);
                put(
                    &kv,
                    format!("during-{index}").as_bytes(),
                    index.to_string().as_bytes(),
                )
                .await;
                acknowledged.store(index + 1, Ordering::Release);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    });

    let path = "/api/stores/7/groups/70/replicas";
    for node in [2, 3] {
        let before = acknowledged.load(Ordering::Acquire);
        let added = change_done(&http, &base, path, json!({"node_id":node})).await;
        assert_eq!(added["replica_id"], node);
        let during = acknowledged.load(Ordering::Acquire) - before;
        assert!(
            during > 0,
            "no write was acknowledged while replica {node} was added"
        );
        eprintln!("add under writes: replica {node} added, {during} writes acknowledged meanwhile");
    }
    stop.store(true, Ordering::Release);
    writer.await.unwrap();
    let written = acknowledged.load(Ordering::Acquire);

    group_until(&http, &base, "three running replicas", |group| {
        group["state"] == "healthy"
            && [1, 2, 3]
                .iter()
                .all(|id| replica(group, *id).is_some_and(|replica| replica["state"] == "running"))
    })
    .await;

    assert_each_replica_holds(&ips, written).await;
    eprintln!("add under writes: {written} acknowledged writes read from each of three replicas");
}

/// What a console does before the replica it adds to group 70 has caught
/// up, and no more: take the replica's id from Group 0, create the store
/// and the replica on node 2, and register the replica and the member on
/// node 1 with each other. Returns the replica's id and the membership
/// epoch the member is in.
async fn leave_a_replica_catching_up(
    console: &crowdb_console_shared::ops::OpContext,
    servers: &[ServerClient],
) -> (u64, u64) {
    use crowdb_protocol::mgmt::{AddStoreRequest, JoinGroupRequest, RemoteReplicaInfo};

    let (member_endpoint, member) = group_on(&servers[0]).await;
    let left = console.membership().allocate_replica_id(7, 70, 2).await.unwrap();
    assert_eq!(left, 2);
    let store = AddStoreRequest {
        store_id: 7,
        port: None,
    };
    servers[1].add_store(&store).await.unwrap();
    let join = JoinGroupRequest {
        replica_id: left,
        peer_endpoint: member_endpoint.clone(),
        bootstrap: None,
        membership_boundary_slot: member.membership_boundary_slot,
    };
    servers[1].join_group(7, 70, &join).await.unwrap();
    let (left_endpoint, joined) = group_on(&servers[1]).await;
    assert!(!joined.local_replica.voting);
    let remote = |replica_id: u64, endpoint: String, voting: bool| RemoteReplicaInfo {
        replica_id,
        endpoint,
        voting,
    };
    servers[0]
        .add_remote_replicas(7, 70, &[remote(left, left_endpoint, false)])
        .await
        .unwrap();
    servers[1]
        .add_remote_replicas(7, 70, &[remote(1, member_endpoint, true)])
        .await
        .unwrap();
    (left, member.membership_epoch)
}

/// A replica that is left catching up, with no membership operation that
/// owns it, is deleted by the leader of Group 0: a console that submitted
/// an addition has nothing to clean up, whatever became of the addition.
/// The members drop their registration of it and its node deletes the
/// group, without a membership change. Add Replica on the same node then
/// goes through under another replica id. The replica that was left holds
/// its node for its own group only: another group gets a replica on that
/// node meanwhile, and keeps it.
#[tokio::test]
#[ignore = "requires two owned release KV nodes"]
async fn a_replica_left_catching_up_is_deleted_and_its_node_gets_a_replica() {
    let (http, base, ips) = setup(2);
    single_replica_group(&http, &base).await;
    let servers: Vec<_> = ips
        .iter()
        .map(|ip| ServerClient::new(format!("http://{ip}:7000")).unwrap())
        .collect();
    let console = crowdb_console_shared::ops::OpContext::new(
        format!("{}:7001", ips[0]),
        ips.iter().map(|ip| format!("http://{ip}:7000")).collect(),
        crowdb_console_shared::ConsoleConfig::default(),
    );
    let before = console.membership().read(7, 70).await.unwrap().unwrap();

    let (left, installed) = leave_a_replica_catching_up(&console, &servers).await;
    let created = Instant::now();

    // Group 71 of the same store is not held by it: it gets a replica on
    // node 2 whether the one group 70 left there is still there or not.
    let path = "/api/stores/7/groups/70/replicas";
    let other = json!({"group_id":71,"replica_id":1,"nodes":[1]});
    request(&http, &base, Method::POST, "/api/stores/7/groups", other, 201).await;
    let other = "/api/stores/7/groups/71/replicas";
    let joined = change_done_of(&http, &base, 71, other, json!({"node_id":2})).await;
    assert_eq!(joined["replica_id"], 2);
    let two_running = |group: &Value| {
        group["state"] == "healthy"
            && [1, 2]
                .iter()
                .all(|id| replica(group, *id).is_some_and(|replica| replica["state"] == "running"))
    };
    group_until_of(&http, &base, 71, "two running replicas of group 71", two_running).await;

    // The leader of Group 0 looks for such replicas every thirty seconds.
    let deadline = created + Duration::from_secs(50);
    loop {
        let hosted = servers[1].topology().await.unwrap();
        let gone = hosted
            .iter()
            .filter(|store| store.store_id == 7)
            .all(|store| store.groups.iter().all(|group| group.group_id != 70));
        if gone && servers[0].list_remote_replicas(7, 70).await.unwrap().is_empty() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "replica {left} is still on node 2 or registered on node 1"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    eprintln!(
        "leftover: replica {left} was deleted {:.1} s after it was left",
        created.elapsed().as_secs_f64()
    );
    // It was no member, and its deletion was no membership change.
    let after = console.membership().read(7, 70).await.unwrap().unwrap();
    assert_eq!(after.record(), before.record());
    let (_, member) = group_on(&servers[0]).await;
    assert_eq!(member.membership_epoch, installed);
    let listed = group_view(&http, &base).await;
    assert_eq!(listed["replicas"].as_array().unwrap().len(), 1, "{listed}");
    assert!(replica(&listed, left).is_none(), "{listed}");
    group_until_of(&http, &base, 71, "group 71 keeps its two replicas", two_running).await;
    request(
        &http,
        &base,
        Method::DELETE,
        &format!("{path}/{left}"),
        Value::Null,
        404,
    )
    .await;

    // The node gets a replica, under an id Group 0 has not given out.
    let added = change_done(&http, &base, path, json!({"node_id":2})).await;
    assert_eq!(added["replica_id"], left + 1);
    group_until(&http, &base, "two running replicas", |group| {
        group["state"] == "healthy"
            && replica(group, left + 1).is_some_and(|replica| replica["state"] == "running")
    })
    .await;
    assert_authoritative_voters(&ips).await;
}

/// The Add Replica request returns when the addition has passed its checks.
/// One that fails afterwards is reported by the group view with its error
/// and leaves the group as it was; the next addition takes its place, under
/// an id that was not given out before.
#[tokio::test]
#[ignore = "requires three owned release KV nodes"]
async fn an_addition_that_fails_after_it_started_is_reported_by_the_group() {
    let (http, base, _ips) = setup(3);
    single_replica_group(&http, &base).await;
    let path = "/api/stores/7/groups/70/replicas";

    // Node 3 does not answer. It may have led Group 0: wait until the
    // console reads Group 0 again. The checks of an addition read Group 0
    // only, so they pass.
    crate::common::control::node("stop", 2).await;
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let response = http
            .get(format!("{base}/api/stores/7/groups/70"))
            .send()
            .await
            .unwrap();
        if response.status().is_success() {
            break;
        }
        let answer = response.text().await.unwrap();
        assert!(Instant::now() < deadline, "Group 0 is not readable: {answer}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let started = request(&http, &base, Method::POST, path, json!({"node_id":3}), 202).await;
    assert_eq!(started["node_id"], 3);

    let failed = group_until(&http, &base, "the addition is reported failed", |group| {
        group["change"]["state"] == "failed"
    })
    .await;
    let change = &failed["change"];
    assert_eq!(change["kind"], "add_replica");
    assert_eq!(change["id"], started["operation_id"]);
    assert_eq!(change["step"], "failed");
    // The id the addition took when it began.
    let taken = change["replica_id"].as_u64().expect("the addition took an id");
    assert_eq!(change["node_id"], 3);
    assert!(
        change["error"].as_str().is_some_and(|error| !error.is_empty()),
        "{failed}"
    );
    assert!(change["finished_unix_ms"].as_u64().is_some(), "{failed}");
    // The group is as it was: one member, no replica left behind, no change recorded.
    assert_eq!(failed["replicas"].as_array().unwrap().len(), 1, "{failed}");
    assert_eq!(failed["membership_state"], "ready");

    // A failed change does not hold the group: the next one starts and
    // replaces it. The id the failed addition took is not given out again.
    let added = change_done(&http, &base, path, json!({"node_id":2})).await;
    assert_eq!(added["replica_id"].as_u64().unwrap(), taken + 1);
    let group = group_view(&http, &base).await;
    assert_eq!(group["change"]["node_id"], 2);
    assert!(group["change"]["error"].is_null(), "{group}");
    assert_eq!(group["replicas"].as_array().unwrap().len(), 2, "{group}");
}

/// A damaged replica is replaced while the group is written to without a
/// pause. The writes go on through the removal and the addition, the new
/// replica starts from the Tree its node held when the journal was damaged,
/// and afterwards every acknowledged write is in the Tree of each replica.
#[tokio::test]
#[ignore = "requires three owned release KV nodes"]
async fn damaged_replica_is_replaced_while_the_group_is_written() {
    use crowdb_paxos_kv_client::{ClientConfig, PaxosKvClient};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;

    let (http, base, ips, kv) = three_replicas_with_data().await;
    let covered = node_two_holds_a_tree_worth_keeping(&kv, &ips).await;
    damage_replica(&http, &base, 2).await;

    // One writer from the damage to the end of the replacement. Key
    // `during-<n>` holds `<n>`; `acknowledged` counts the puts that returned.
    let kv = Arc::new(PaxosKvClient::new(ClientConfig::new(
        ips.iter().map(|ip| format!("http://{ip}:7000")).collect(),
    )));
    let stop = Arc::new(AtomicBool::new(false));
    let acknowledged = Arc::new(AtomicU64::new(0));
    let writer = tokio::spawn({
        let (kv, stop, acknowledged) = (kv.clone(), stop.clone(), acknowledged.clone());
        async move {
            while !stop.load(Ordering::Acquire) {
                let index = acknowledged.load(Ordering::Acquire);
                put(
                    &kv,
                    format!("during-{index}").as_bytes(),
                    index.to_string().as_bytes(),
                )
                .await;
                acknowledged.store(index + 1, Ordering::Release);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    });
    // The group has been written to since the damage when the replacement starts.
    let deadline = Instant::now() + Duration::from_secs(30);
    while acknowledged.load(Ordering::Acquire) < 20 {
        assert!(Instant::now() < deadline, "the damaged group takes no writes");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let before = acknowledged.load(Ordering::Acquire);
    let servers: Vec<_> = ips
        .iter()
        .map(|ip| ServerClient::new(format!("http://{ip}:7000")).unwrap())
        .collect();
    let watch = super::web_reconfiguration::Watch::start(&servers);
    let path = "/api/stores/7/groups/70/replicas/2/replace";
    let replaced = change_done(&http, &base, path, Value::Null).await;
    assert_eq!(replaced["replica_id"], 4);
    let during = acknowledged.load(Ordering::Acquire) - before;
    assert!(during > 0, "no write was acknowledged during the replacement");
    stop.store(true, Ordering::Release);
    writer.await.unwrap();
    let written = acknowledged.load(Ordering::Acquire);
    eprintln!("replace under writes: {before} writes before, {during} during the replacement");

    assert_started_from_the_local_tree(4, covered).await;
    let (_, installed) = group_on(&servers[1]).await;
    watch.assert_replacement(2, &installed, covered);
    watch.end().await;
    group_until(&http, &base, "three running replicas", |group| {
        group["state"] == "healthy"
            && [1, 3, 4]
                .iter()
                .all(|id| replica(group, *id).is_some_and(|replica| replica["state"] == "running"))
    })
    .await;
    assert_each_replica_holds(&ips, written).await;
}
