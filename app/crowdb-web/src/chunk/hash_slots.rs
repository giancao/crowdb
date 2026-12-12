// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Bounded owner-specific windows over validated fixed hash slot maps.

use axum::extract::{Query, State};
use crowdb_console_shared::ops::chunk::{self as chunk_ops, HashSlotParams, HashSlotRequest};
use serde::Deserialize;

use super::{op_context, query_error, Response};
use crate::state::AppState;

#[derive(Deserialize)]
pub(crate) struct HashSlotQuery {
    layer: String,
    instance_id: Option<u64>,
    store_id: Option<u64>,
    group_id: Option<u64>,
    after: Option<u16>,
    generation: Option<u64>,
    limit: Option<usize>,
    view: Option<String>,
}

pub(crate) async fn list(State(state): State<AppState>, Query(query): Query<HashSlotQuery>) -> Response {
    let request = HashSlotRequest::new(&HashSlotParams {
        layer: &query.layer,
        instance_id: query.instance_id,
        store_id: query.store_id,
        group_id: query.group_id,
        after: query.after,
        generation: query.generation,
        limit: query.limit,
        view: query.view.as_deref(),
    })
    .map_err(query_error)?;
    let ctx = op_context(&state).await?;
    let answer = chunk_ops::hash_slots(&ctx, &request).await.map_err(query_error)?;
    Ok(axum::Json(answer.to_json()))
}
