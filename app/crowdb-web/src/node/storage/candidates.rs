// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The removed disks of a node, which Group 0 keeps also when the medium is gone.

use axum::{
    extract::{Path, Query, State},
    Json,
};
use crowdb_console_shared::ops::disk::candidates::{self, RemovedPage};
use serde::Deserialize;

use super::{failure, hardware, Failure};
use crate::state::AppState;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PageQuery {
    after: Option<String>,
    #[serde(default = "page_limit")]
    limit: u32,
}
fn page_limit() -> u32 {
    32
}

pub(crate) async fn list(
    State(state): State<AppState>,
    Path(node): Path<u64>,
    Query(query): Query<PageQuery>,
) -> Result<Json<RemovedPage>, Failure> {
    let hardware = hardware(&state).await?;
    candidates::removed_page(&hardware, node, query.after.as_deref(), query.limit)
        .await
        .map(Json)
        .map_err(failure)
}
