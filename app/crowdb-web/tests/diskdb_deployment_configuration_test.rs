// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use serde_json::json;

#[test]
fn explicit_diskdb_ranges_keep_adjacent_host_instances_disjoint() {
    use crowdb_console_shared::config::NodeEntry;
    use crowdb_web::diskdb::{configuration_for_tests, DeployDiskdbBody};
    let node: NodeEntry = serde_json::from_value(json!({
        "id":1,"rack_id":1,"host":"127.0.0.1","ssh_port":2222,"ssh_user":"crowdb"
    }))
    .unwrap();
    let mut used = std::collections::BTreeSet::new();
    for offset in 0..3 {
        let body: DeployDiskdbBody = serde_json::from_value(json!({
            "http_port":crowdb_protocol::DISKDB_HTTP_BASE+offset,
            "rpc_port":crowdb_protocol::DISKDB_RPC_BASE+offset
        }))
        .unwrap();
        let config = configuration_for_tests(&node, &["http://127.0.0.1:10000".into()], &body)
            .unwrap_or_else(|(_, body)| panic!("{}", body.error));
        let config: toml::Value = toml::from_str(&config).unwrap();
        for (field, base) in [
            ("http_listen_addr", crowdb_protocol::DISKDB_HTTP_BASE),
            ("rpc_listen_addr", crowdb_protocol::DISKDB_RPC_BASE),
        ] {
            let address = config["server"][field].as_str().unwrap();
            assert_eq!(address, format!("127.0.0.1:{}", base + offset));
            assert!(used.insert(address.to_owned()));
        }
    }
    let legacy: DeployDiskdbBody = serde_json::from_value(json!({"rpc_port":7100})).unwrap();
    let config =
        configuration_for_tests(&node, &[], &legacy).unwrap_or_else(|(_, body)| panic!("{}", body.error));
    let config: toml::Value = toml::from_str(&config).unwrap();
    assert_eq!(
        config["server"]["rpc_listen_addr"].as_str(),
        Some("127.0.0.1:7100")
    );
}

/// The generated file names what the node and this deployment decide and
/// nothing else: tunables come from the service's defaults and the node's
/// override file, and a request cannot carry one.
#[test]
fn generated_diskdb_configuration_holds_only_what_the_node_decides() {
    use crowdb_console_shared::config::NodeEntry;
    use crowdb_web::diskdb::{configuration_for_tests, DeployDiskdbBody};
    let node: NodeEntry = serde_json::from_value(json!({
        "id":1,"rack_id":1,"host":"127.0.0.1","ssh_port":2222,"ssh_user":"crowdb"
    }))
    .unwrap();
    let body: DeployDiskdbBody =
        serde_json::from_value(json!({"rpc_port":7100,"keepalive_interval_secs":3})).unwrap();
    let config = configuration_for_tests(&node, &["http://127.0.0.1:10000".into()], &body)
        .unwrap_or_else(|(_, body)| panic!("{}", body.error));
    let config: toml::Table = toml::from_str(&config).unwrap();
    assert_eq!(config.keys().collect::<Vec<_>>(), ["server"]);
    let mut keys: Vec<_> = config["server"].as_table().unwrap().keys().cloned().collect();
    keys.sort();
    assert_eq!(
        keys,
        [
            "http_listen_addr",
            "instance_id",
            "kv_server_mgmt_seeds",
            "rpc_listen_addr"
        ]
    );
}
