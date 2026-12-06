// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! A disk from a file the monitor of the node creates.

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    Json,
};
use crowdb_console_shared::ops::disk::{self, file};
use crowdb_protocol::mgmt::node::storage::{FilePreparation, FilePreparationPage};
use serde::Deserialize;

use super::{access, failure, Failure};
use crate::state::AppState;

const WAITING: &str = "File disk creation is waiting for Group 0";

#[derive(Deserialize)]
pub(crate) struct FilePageQuery {
    after: Option<String>,
    #[serde(default = "page_limit")]
    limit: u32,
}
fn page_limit() -> u32 {
    file::PAGE_LIMIT
}

pub(crate) async fn create(
    State(state): State<AppState>,
    Path(node_id): Path<u64>,
    Json(body): Json<file::FileDisk>,
) -> Result<(StatusCode, Json<FilePreparation>), Failure> {
    body.zone_size_bytes().map_err(failure)?;
    let access = access(&state, WAITING).await?;
    let accepted = file::add(&access, node_id, &body).await.map_err(failure)?;
    Ok((StatusCode::ACCEPTED, Json(accepted)))
}

pub(crate) async fn status(
    State(state): State<AppState>,
    Path((node_id, operation_id)): Path<(u64, String)>,
) -> Result<Json<FilePreparation>, Failure> {
    disk::operation_id(&operation_id).map_err(failure)?;
    let access = access(&state, WAITING).await?;
    file::status(&access, node_id, &operation_id)
        .await
        .map(Json)
        .map_err(failure)
}

pub(crate) async fn list(
    State(state): State<AppState>,
    Path(node_id): Path<u64>,
    Query(query): Query<FilePageQuery>,
) -> Result<Json<FilePreparationPage>, Failure> {
    file::page_request(query.after.as_deref(), query.limit).map_err(failure)?;
    let access = access(&state, WAITING).await?;
    file::page(&access, node_id, query.after, query.limit)
        .await
        .map(Json)
        .map_err(failure)
}
