// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crate::state::AppState;

use axum::{extract::State, Json};
use crowdb_console_shared::config::ServiceType;
use crowdb_paxos_kv_client::{HardwareClient, ServiceRegistryClient};
use serde_json::{json, Value};
use std::collections::HashSet;

pub(super) async fn storage(State(state): State<AppState>) -> Json<Value> {
    let reason = tokio::time::timeout(std::time::Duration::from_secs(2), storage_wait_reason(&state))
        .await
        .unwrap_or_else(|_| Some("Waiting: DiskIO ownership probe timed out".into()));
    Json(json!({"ready": reason.is_none(), "reason": reason}))
}

pub(super) async fn storage_wait_reason(state: &AppState) -> Option<String> {
    let servers = state.config.read().unwrap().servers.clone();
    let diskio: Vec<_> = servers
        .iter()
        .filter(|server| server.service_type == ServiceType::Diskio)
        .collect();
    let client = state.kv_client().await;
    let registry = ServiceRegistryClient::from_shared(client.clone());
    let Ok(instances) = registry.read_all_diskio_instances().await else {
        return Some("Waiting: live DiskIO ownership registry is unavailable".into());
    };
    let hardware = HardwareClient::from_shared(client.clone());
    let Ok(groups) = hardware.list_disk_groups().await else {
        return Some("Waiting: disk-group hardware is unavailable".into());
    };
    if diskio.is_empty() || groups.is_empty() {
        return Some("Waiting: configure disk groups and publish live DiskIO ownership".into());
    }
    let mut owned = HashSet::new();
    for server in diskio {
        let instance = instances.iter().find(|(_, value)| {
            server.rpc_url.as_deref().is_some_and(|endpoint| {
                rpc_address(endpoint).is_some_and(|address| Some(address) == rpc_address(&value.rpc_endpoint))
            })
        });
        let ownership = instance
            .and_then(|(_, value)| value.extra.as_ref())
            .and_then(|extra| extra.diskdb.as_ref());
        let Some(ownership) = ownership else {
            return Some(format!(
                "Waiting: {} must publish live disk-group ownership",
                server.id
            ));
        };
        owned.extend(ownership.owned_dg_ids.iter().copied());
    }
    if groups.iter().any(|group| !owned.contains(&group.dg_id)) {
        return Some("Waiting: every configured disk group needs live DiskIO ownership".into());
    }
    if let Err(error) = crowdb_console_shared::deployment::services::diskdb_storage_ready(client).await {
        return Some(format!("Waiting: {error}"));
    }
    None
}

pub(super) async fn chunk_kv_wait_reason(state: &AppState) -> Option<String> {
    let registry = ServiceRegistryClient::from_shared(state.kv_client().await);
    if registry.read_all_chunkdb_instances().await.is_err() {
        return Some("Waiting: live ChunkDB registry is unavailable".into());
    }
    None
}

fn rpc_address(endpoint: &str) -> Option<(String, u16)> {
    let url = reqwest::Url::parse(&if endpoint.contains("://") {
        endpoint.to_owned()
    } else {
        format!("tcp://{endpoint}")
    })
    .ok()?;
    Some((url.host_str()?.to_owned(), url.port()?))
}
