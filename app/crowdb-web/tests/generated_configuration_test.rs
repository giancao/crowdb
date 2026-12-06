// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_console_shared::config::NodeEntry;
use crowdb_web::generated_configuration_for_tests;
use serde_json::{json, Value};

async fn generated(request: Value) -> Value {
    let node: NodeEntry = serde_json::from_value(json!({
        "id":1,"rack_id":1,"host":"127.0.0.1","ssh_port":2222,"ssh_user":"crowdb"
    }))
    .unwrap();
    generated_configuration_for_tests(request, &["http://127.0.0.1:10000".into()], &node).await
}

fn keys(table: &Value) -> Vec<&str> {
    let mut keys: Vec<_> = table.as_object().unwrap().keys().map(String::as_str).collect();
    keys.sort_unstable();
    keys
}

#[tokio::test]
async fn generated_chunk_kv_configuration_holds_only_what_the_node_and_its_deployment_decide() {
    let request =
        json!({"kind":"chunk-kv","instance_id":1,"http_port":7400,"rpc_port":7401,"metadata_store_id":0});
    let config = generated(request.clone()).await;
    assert_eq!(
        keys(&config),
        [
            "group0_mgmt_seeds",
            "http_advertise_addr",
            "http_listen_addr",
            "instance_id",
            "node_id",
            "rpc_advertise_addr",
            "rpc_listen_addr",
            "storage"
        ]
    );
    assert_eq!(config["storage"], json!({"metadata_store_id":0}));

    let mut local = request;
    local["local_deployment"] = json!(true);
    local["local_mirror_copies"] = json!(1);
    assert_eq!(
        generated(local).await["storage"],
        json!({"metadata_store_id":0,"stream_mirror_copies":1,"tree_strip_capacity_bytes":1024 * 1024})
    );
}

#[tokio::test]
async fn generated_access_configuration_holds_only_what_the_node_and_its_deployment_decide() {
    let config = generated(json!({
        "kind":"access-server","instance_id":1,"http_port":9000,"s3_port":9001,"health_port":9002,"dataset_port":9003
    }))
    .await;
    assert_eq!(keys(&config), ["common", "dataset", "health", "iceberg", "s3"]);
    assert_eq!(config["dataset"], json!({"listen":"127.0.0.1:9003"}));
    assert_eq!(config["health"], json!({"listen":"127.0.0.1:9002"}));
    assert_eq!(config["iceberg"], json!({"listen":"127.0.0.1:9000"}));
    assert_eq!(
        config["s3"],
        json!({"listen":"127.0.0.1:9001","tenant":"default","region":"us-east-1"})
    );
}
