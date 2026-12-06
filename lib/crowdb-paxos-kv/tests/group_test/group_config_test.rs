// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Unit tests for `PxGroupConfig` encode/decode. Its persistence is the
//! group entry of `node-config.json`, tested in `node_config_test.rs`.

use crowdb_paxos_kv::cluster::group_config::{PxGroupConfig, PxGroupMember};

#[test]
fn roundtrip_config() {
    let cfg = PxGroupConfig {
        group_id: 7,
        term: 3,
        members: vec![
            PxGroupMember {
                replica_id: 1,
                endpoint: "127.0.0.1:10001".into(),
                voting: true,
            },
            PxGroupMember {
                replica_id: 2,
                endpoint: "127.0.0.1:10002".into(),
                voting: true,
            },
            PxGroupMember {
                replica_id: 3,
                endpoint: "127.0.0.1:10003".into(),
                voting: true,
            },
        ],
        ..Default::default()
    };
    let encoded = cfg.encode();
    let decoded = PxGroupConfig::decode(&encoded).expect("decode");
    assert_eq!(cfg, decoded);
}
