// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! A request to bring a disk Online; the owner of its disk group completes it.

use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use crowdb_console_shared::ops::disk::{
    self,
    lifecycle::{self, OnlineOperation},
};

use super::{access, failure, lifecycle::Revision, Failure};
use crate::state::AppState;

pub(crate) async fn request(
    State(state): State<AppState>,
    Path((node, group, disk)): Path<(u64, u64, String)>,
    Json(body): Json<Revision>,
) -> Result<(StatusCode, Json<OnlineOperation>), Failure> {
    let expected = body.parse()?;
    disk::disk_id(&disk).map_err(failure)?;
    let access = access(&state, "Original medium check is waiting for Group 0").await?;
    let key = disk::disk_key(&access.hardware, node, group, &disk)
        .await
        .map_err(failure)?;
    let operation = lifecycle::online(&access, &key, expected)
        .await
        .map_err(failure)?;
    Ok((StatusCode::ACCEPTED, Json(operation)))
}
