// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Add a removed disk again: its original medium is checked, and it returns Offline.

use axum::{
    extract::{Path, State},
    Json,
};
use crowdb_console_shared::ops::disk::{
    self,
    lifecycle::{self, Readded},
};
use serde::Deserialize;

use super::{access, failure, Failure};
use crate::state::AppState;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RejoinRequest {
    removal_operation_id: String,
}

pub(crate) async fn rejoin(
    State(state): State<AppState>,
    Path((node_id, group, disk)): Path<(u64, u64, String)>,
    Json(body): Json<RejoinRequest>,
) -> Result<Json<Readded>, Failure> {
    lifecycle::removal_operation(&body.removal_operation_id).map_err(failure)?;
    disk::disk_id(&disk).map_err(failure)?;
    let access = access(&state, "Original medium check is waiting for Group 0").await?;
    let key = disk::disk_key(&access.hardware, node_id, group, &disk)
        .await
        .map_err(failure)?;
    lifecycle::readd(&access, &key, &body.removal_operation_id)
        .await
        .map(Json)
        .map_err(failure)
}
