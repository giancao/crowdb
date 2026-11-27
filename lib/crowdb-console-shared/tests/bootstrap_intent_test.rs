// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_console_shared::bootstrap_intent::BootstrapIntent;
use crowdb_console_shared::config::{ConsoleConfig, NodeEntry, RackEntry, ServerEntry, ServiceType};

fn config() -> ConsoleConfig {
    let mut config = ConsoleConfig::default();
    config.racks.push(RackEntry {
        id: 1,
        name: "rack-one".into(),
    });
    config.nodes.push(NodeEntry {
        id: 1,
        rack_id: 1,
        host: "127.0.0.1".into(),
        ssh_port: 22,
        ssh_user: "operator".into(),
        ssh_key: None,
        ssh_password: None,
        ssh_credential_ref: Some("ops-key".into()),
    });
    config.servers.push(ServerEntry {
        access_origins: std::collections::BTreeMap::new(),
        id: "kv-1".into(),
        url: "http://127.0.0.1:10000".into(),
        node_id: Some(1),
        rpc_url: Some("127.0.0.1:10100".into()),
        rest_port: Some(10000),
        rpc_port: Some(10100),
        auto_start: true,
        binary: Some("/private/bin/crowdb-paxos-kv-server".into()),
        election_profile: None,
        pid: Some(42),
        service_type: ServiceType::PaxosKv,
        rpc_workers: None,
        no_fsync: false,
    });
    config
}

#[test]
fn intent_restores_only_bootstrap_inputs() {
    let intent = BootstrapIntent::capture(&config(), &[1]).unwrap();
    assert_eq!(intent.members(), [1]);
    let body = serde_json::to_string(&intent).unwrap();
    assert!(!body.contains("/private/bin"));
    assert!(!body.contains("pid"));
    let restored = intent.to_config();
    assert_eq!(restored.racks[0].name, "rack-one");
    assert_eq!(restored.nodes[0].ssh_credential_ref.as_deref(), Some("ops-key"));
    assert!(restored.servers[0].pid.is_none());
    assert!(restored.servers[0].binary.is_none());
    assert_eq!(BootstrapIntent::capture(&restored, &[1]).unwrap(), intent);

    let mut changed = config();
    changed.racks[0].name = "other".into();
    assert_ne!(BootstrapIntent::capture(&changed, &[1]).unwrap(), intent);
}

#[test]
fn intent_rejects_inline_secrets_and_repeated_members() {
    let mut config = config();
    config.nodes[0].ssh_key = Some("/private/id_ed25519".into());
    assert!(BootstrapIntent::capture(&config, &[1]).is_err());
    config.nodes[0].ssh_key = None;
    assert!(BootstrapIntent::capture(&config, &[1, 1]).is_err());
    assert!(BootstrapIntent::capture(&config, &[1]).is_ok());
}
