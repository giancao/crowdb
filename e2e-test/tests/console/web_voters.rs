// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crate::common::management::{addresses, client, request};
use crowdb_protocol::port::ports::WEB_BASE;
use reqwest::{Client, Method};
use serde_json::Value;

/// The fixture admitted every node and formed Group 0 on the first `count`; the Web console of the
/// node after them answers.
pub(super) fn setup(count: usize) -> (Client, String, Vec<String>) {
    let ips = addresses(count + 1);
    let base = format!("http://{}:{WEB_BASE}", ips[count]);
    (client(), base, ips[..count].to_vec())
}

pub(super) async fn replicas(http: &Client, base: &str) -> Value {
    request(
        http,
        base,
        Method::GET,
        "/api/stores/7/groups/70/replicas",
        Value::Null,
        200,
    )
    .await
}

/// The directory a node's KV server keeps its state in, on the host.
pub(super) fn kv_root(data: &str, node: usize) -> std::path::PathBuf {
    let data = std::path::Path::new(data);
    let under_monitor = data.join(format!("kv/node-{node}"));
    if under_monitor.is_dir() {
        under_monitor
    } else {
        data.join("kv")
    }
}

/// How long a group whose members run and reach each other may take to have
/// a leader. The nodes use the election preset of `overrides/kv.toml`: a
/// member grants no vote for 0.8 s after it heard a leader (the lease), and a
/// round takes a timeout of 0.3 to 0.6 s. The budget is the ten seconds a
/// case allows an election, not what one takes.
pub(super) const ELECTION: std::time::Duration = std::time::Duration::from_secs(10);

/// How long Group 0 and then a data group may take to have leaders after
/// their nodes started or after a leader's node stopped: on top of two
/// elections, a restarted member waits for its monitor to verify the peer
/// addresses (a round every 3 s, read by the KV server every second).
pub(super) const RECOVERY: std::time::Duration = std::time::Duration::from_secs(24);
