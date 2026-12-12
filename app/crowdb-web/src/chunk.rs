// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Bounded, read-only `ChunkDB` diagnostics with routed detail and real placements.

pub(crate) mod hash_slots;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use crowdb_console_shared::ops::chunk::{
    self as chunk_ops, ChunkListRequest, ChunkQueryError, PxgroupChunkRequest,
};
use serde::Deserialize;
use serde_json::Value;

use crate::error::{err_400, err_404, err_409, err_502, ErrorBody};
use crate::state::AppState;

type Response = Result<Json<Value>, (StatusCode, Json<ErrorBody>)>;

fn query_error(error: ChunkQueryError) -> (StatusCode, Json<ErrorBody>) {
    match error {
        ChunkQueryError::Invalid(message) => err_400(message),
        ChunkQueryError::NotFound(message) => err_404(message),
        ChunkQueryError::Conflict(message) => err_409(message),
        ChunkQueryError::Unavailable(message) => err_502(message),
    }
}

async fn op_context(
    state: &AppState,
) -> Result<crowdb_console_shared::ops::OpContext, (StatusCode, Json<ErrorBody>)> {
    state
        .op_context()
        .await
        .map_err(|error| err_502(error.to_string()))
}

#[derive(Default, Deserialize)]
pub(crate) struct ListQuery {
    #[serde(default)]
    prefix: String,
    chunk_type: Option<i32>,
    after: Option<String>,
    limit: Option<u32>,
}

pub(crate) async fn list(State(state): State<AppState>, Query(query): Query<ListQuery>) -> Response {
    let request = ChunkListRequest::new(
        &query.prefix,
        query.chunk_type,
        query.after.as_deref(),
        query.limit,
    )
    .map_err(query_error)?;
    let ctx = op_context(&state).await?;
    let page = chunk_ops::list_chunks(&ctx, &state.chunk_rpc_transport, &request)
        .await
        .map_err(query_error)?;
    Ok(Json(page.to_json()))
}

#[derive(Debug, Deserialize)]
pub(crate) struct PxgroupListQuery {
    #[serde(default)]
    start_after: Option<String>,
    limit: Option<u32>,
    chunk_type: Option<i32>,
}

/// Scan only `ChunkDB` chunk records owned by one Paxos group directly through
/// the KV client. Other KV records in the group are intentionally excluded.
pub(crate) async fn pxgroup_list(
    State(state): State<AppState>,
    Path((store_id, group_id)): Path<(u64, u64)>,
    Query(query): Query<PxgroupListQuery>,
) -> Response {
    let request = PxgroupChunkRequest::new(
        store_id,
        group_id,
        query.start_after.as_deref(),
        query.limit,
        query.chunk_type,
    )
    .map_err(query_error)?;
    let ctx = op_context(&state).await?;
    let page = chunk_ops::list_pxgroup_chunks(&ctx, &request)
        .await
        .map_err(query_error)?;
    Ok(Json(page.to_json()))
}

pub(crate) async fn detail(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let chunk_id = chunk_ops::parse_chunk_id(&id).map_err(query_error)?;
    let ctx = op_context(&state).await?;
    let detail = chunk_ops::chunk_detail(
        &ctx,
        &state.chunk_rpc_transport,
        state.observation.route_refresh_interval_ms,
        chunk_id,
    )
    .await
    .map_err(query_error)?;
    Ok(Json(detail.to_json()))
}
