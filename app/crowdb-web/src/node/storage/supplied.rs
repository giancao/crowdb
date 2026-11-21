// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! A disk from a device the monitor of the node has discovered.

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    Json,
};
use crowdb_console_shared::ops::disk::{
    self,
    device::{self, DeviceOperation, DeviceOperationPage, SuppliedDevice},
};
use serde::Deserialize;

use super::{access, failure, Failure};
use crate::state::AppState;

const WAITING: &str = "Join is waiting for Group 0";

#[derive(Deserialize)]
pub(crate) struct PageQuery {
    after: Option<String>,
    #[serde(default = "page_limit")]
    limit: u32,
}
fn page_limit() -> u32 {
    device::PAGE_LIMIT
}

pub(crate) async fn create(
    State(state): State<AppState>,
    Path(node_id): Path<u64>,
    Json(body): Json<SuppliedDevice>,
) -> Result<(StatusCode, Json<DeviceOperation>), Failure> {
    body.reviewed().map_err(failure)?;
    let access = access(&state, WAITING).await?;
    let accepted = device::add(&access, node_id, &body).await.map_err(failure)?;
    Ok((StatusCode::ACCEPTED, Json(accepted)))
}

pub(crate) async fn list(
    State(state): State<AppState>,
    Path(node): Path<u64>,
    Query(query): Query<PageQuery>,
) -> Result<Json<DeviceOperationPage>, Failure> {
    device::page_request(query.after.as_deref(), query.limit).map_err(failure)?;
    let access = access(&state, WAITING).await?;
    device::page(&access, node, query.after, query.limit)
        .await
        .map(Json)
        .map_err(failure)
}

pub(crate) async fn status(
    State(state): State<AppState>,
    Path((node, id)): Path<(u64, String)>,
) -> Result<Json<Option<DeviceOperation>>, Failure> {
    disk::operation_id(&id).map_err(failure)?;
    let access = access(&state, WAITING).await?;
    device::status(&access, node, &id)
        .await
        .map(Json)
        .map_err(failure)
}
