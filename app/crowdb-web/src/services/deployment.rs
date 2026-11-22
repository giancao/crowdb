// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use crowdb_console_shared::config::ServiceType;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::Failure;
use crate::{error::err_400, state::AppState};

mod chunk_hash_slots;
mod credentials;
mod geometry;
mod launch;
pub(super) mod planned;
mod policy;
mod remote;

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(super) enum Kind {
    Chunkdb,
    Diskio,
    ChunkKv,
    AccessServer,
}

impl Kind {
    fn service_type(self) -> ServiceType {
        match self {
            Self::Chunkdb => ServiceType::Chunkdb,
            Self::Diskio => ServiceType::Diskio,
            Self::ChunkKv => ServiceType::ChunkKv,
            Self::AccessServer => ServiceType::AccessServer,
        }
    }
    fn name(self) -> &'static str {
        match self {
            Self::Chunkdb => "chunkdb",
            Self::Diskio => "diskio",
            Self::ChunkKv => "chunk-kv",
            Self::AccessServer => "access-server",
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Deploy {
    kind: Kind,
    #[serde(deserialize_with = "deserialize_id")]
    instance_id: u64,
    #[serde(default)]
    http_port: Option<u16>,
    #[serde(default)]
    rpc_port: Option<u16>,
    #[serde(default)]
    s3_port: Option<u16>,
    #[serde(default)]
    dataset_port: Option<u16>,
    #[serde(default)]
    health_port: Option<u16>,
    #[serde(default)]
    disk_group_id: Option<u64>,
    #[serde(default)]
    metadata_store_id: Option<u64>,
    #[serde(default)]
    bootstrap_group_id: Option<u64>,
    #[serde(default)]
    local_deployment: Option<bool>,
    #[serde(default)]
    local_mirror_copies: Option<u32>,
}

impl Deploy {
    fn local(&self) -> bool {
        self.local_deployment.unwrap_or(false)
    }
    fn local_copies(&self) -> u32 {
        self.local_mirror_copies.unwrap_or(1)
    }
}

/// The configuration a deploy request for Chunk-KV or the access server commits.
///
/// # Panics
/// Panics on a request of another kind and on one its generator rejects.
#[cfg(feature = "test-util")]
pub async fn generated_configuration_for_tests(
    request: Value,
    seeds: &[String],
    node: &crowdb_console_shared::config::NodeEntry,
) -> Value {
    let body: Deploy = serde_json::from_value(request).unwrap();
    match body.kind {
        Kind::ChunkKv => launch::chunk_kv_config(&body, seeds, node)
            .await
            .unwrap_or_else(|_| panic!("the Chunk-KV request is rejected")),
        Kind::AccessServer => launch::access_config(&body, seeds, node),
        Kind::Chunkdb | Kind::Diskio => panic!("the kind is generated elsewhere"),
    }
}

fn deserialize_id<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    let value = Value::deserialize(deserializer)?;
    match value {
        Value::String(value) => value
            .parse()
            .map_err(|_| serde::de::Error::custom("Invalid instance ID")),
        Value::Number(value) => value
            .as_u64()
            .ok_or_else(|| serde::de::Error::custom("Invalid instance ID")),
        _ => Err(serde::de::Error::custom("Instance ID must be a decimal integer")),
    }
}

pub(super) async fn deploy(
    State(state): State<AppState>,
    Path(node_id): Path<u64>,
    Json(body): Json<Deploy>,
) -> Result<(StatusCode, Json<Value>), (StatusCode, Json<Value>)> {
    let kind = body.kind.name();
    let listeners = json!({"http_port":body.http_port,"rpc_port":body.rpc_port,"s3_port":body.s3_port,"health_port":body.health_port,"dataset_port":body.dataset_port});
    deploy_inner(state, node_id, body).await.map_err(|(status, Json(error))| {
        (status, Json(json!({"error":error.error,"service":kind,"node_id":node_id,"listeners":listeners,"retryable":true})))
    })
}

async fn deploy_inner(
    state: AppState,
    node_id: u64,
    mut body: Deploy,
) -> Result<(StatusCode, Json<Value>), Failure> {
    policy::apply(&state, &mut body)?;
    validate(&body)?;
    remote::deploy(&state, node_id, &body).await
}

fn validate(body: &Deploy) -> Result<(), Failure> {
    if body
        .local_mirror_copies
        .is_some_and(|copies| !body.local() || !matches!(copies, 1 | 2))
    {
        return Err(err_400(
            "Local mirror copies must be one or two and require local deployment",
        ));
    }
    if body.instance_id == 0 || body.instance_id > (u64::MAX >> 1) {
        return Err(err_400("Instance ID must be in 1..=9223372036854775807"));
    }
    let mut ports = match body.kind {
        Kind::Diskio => vec![body.rpc_port],
        Kind::AccessServer => vec![body.http_port, body.s3_port, body.health_port],
        _ => vec![body.http_port, body.rpc_port],
    };
    if body.dataset_port.is_some() {
        ports.push(body.dataset_port);
    }
    if ports.iter().any(|port| port.map_or(true, |port| port == 0))
        || ports.len() != ports.iter().collect::<std::collections::HashSet<_>>().len()
    {
        return Err(err_400("Every listener needs a distinct port in 1..=65535"));
    }
    if matches!(body.kind, Kind::ChunkKv) && body.metadata_store_id.is_none() {
        return Err(err_400("Chunk-KV requires a metadata store"));
    }
    if body.bootstrap_group_id == Some(0) {
        return Err(err_400("Partition journal metadata must use a non-system group"));
    }
    if (!matches!(body.kind, Kind::Diskio) && body.disk_group_id.is_some())
        || (!matches!(body.kind, Kind::ChunkKv)
            && (body.metadata_store_id.is_some() || body.bootstrap_group_id.is_some()))
        || (!matches!(body.kind, Kind::AccessServer) && body.s3_port.is_some())
        || (!matches!(body.kind, Kind::AccessServer) && body.dataset_port.is_some())
        || (!matches!(body.kind, Kind::AccessServer) && body.health_port.is_some())
        || (matches!(body.kind, Kind::AccessServer) && body.rpc_port.is_some())
        || (matches!(body.kind, Kind::Diskio) && body.http_port.is_some())
    {
        return Err(err_400(
            "Deployment parameters do not match the selected service type",
        ));
    }
    if [
        body.metadata_store_id,
        body.bootstrap_group_id,
        body.disk_group_id,
    ]
    .into_iter()
    .flatten()
    .any(|id| id > i64::MAX as u64)
    {
        return Err(err_400("Deployment IDs must fit signed 64-bit TOML integers"));
    }
    Ok(())
}
