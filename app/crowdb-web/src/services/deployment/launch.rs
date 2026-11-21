// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_console_shared::config::NodeEntry;
use serde_json::json;

use super::Deploy;
use crate::{error::err_502, services::Failure};

pub(super) async fn chunk_kv_config(
    body: &Deploy,
    seeds: &[String],
    node: &NodeEntry,
) -> Result<serde_json::Value, Failure> {
    let store = body.metadata_store_id.unwrap();
    let mut config = json!({ "instance_id":body.instance_id, "node_id":node.id,
        "rpc_listen_addr":format!("{}:{}",node.host,body.rpc_port.unwrap()),
        "rpc_advertise_addr":format!("{}:{}",node.host,body.rpc_port.unwrap()),
        "http_listen_addr":format!("{}:{}",node.host,body.http_port.unwrap()),
        "http_advertise_addr":format!("{}:{}",node.host,body.http_port.unwrap()),
        "group0_mgmt_seeds":seeds, "storage":{"metadata_store_id":store,"stream_mirror_copies":if body.local() {body.local_copies()} else {2}},
    });
    if body.local() {
        config["storage"]["tree_strip_capacity_bytes"] = json!(1024 * 1024);
    }
    if let Some(bytes) = body.stream_chunk_capacity_bytes {
        config["storage"]["stream_chunk_capacity_bytes"] = json!(bytes);
    }
    if let Some(group) = body.bootstrap_group_id {
        let client = crowdb_paxos_kv_client::PaxosKvClient::new(crowdb_paxos_kv_client::ClientConfig::new(
            seeds.to_vec(),
        ));
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            client.get(
                store,
                group,
                b"console-deployment-probe",
                crowdb_paxos_kv_client::ReadMode::Linearizable,
                None,
            ),
        )
        .await
        .map_err(|_| err_502("Metadata group readiness probe timed out"))?
        .map_err(|error| err_502(format!("Metadata group is not readable: {error}")))?;
        let (high, low) = uuid::Uuid::new_v4().as_u64_pair();
        let high = high & (u64::MAX >> 1);
        let low = low & (u64::MAX >> 1);
        config["bootstrap_partition"] = json!({"partition_id":{"high":high,"low":low},
            "tree_id":low.max(1), "stream_name":{"high":high,"low":low ^ 1}, "owner_epoch":1,"metadata_group_id":group});
    }
    Ok(config)
}

pub(super) fn access_config(body: &Deploy, seeds: &[String], node: &NodeEntry) -> serde_json::Value {
    let mut config = json!({ "common":{"management_seeds":seeds},
        "health":{"listen":format!("{}:{}",node.host,body.health_port.unwrap())},
        "s3":{"listen":format!("{}:{}",node.host,body.s3_port.unwrap()),"tenant":"default","region":"us-east-1"},
        "iceberg":{"listen":format!("{}:{}",node.host,body.http_port.unwrap())},
    });
    if let Some(port) = body.dataset_port {
        config["dataset"] = json!({"listen":format!("{}:{port}",node.host),"request_timeout_seconds":60});
    }
    if body.local() {
        config["deployment"] = json!({"mode":"local","max_node_failures":0});
        config["small_write"] =
            json!({"mirror_copies":body.local_copies(),"conversion_enabled":false,"ec_data":2,"ec_code":1});
        for name in ["s3", "iceberg"] {
            config[name]["large_mirror_copies"] = json!(body.local_copies());
        }
        config["s3"]["small_write"] =
            json!({"mirror_copies":body.local_copies(),"conversion_enabled":false,"ec_data":2,"ec_code":1});
    }
    config
}
