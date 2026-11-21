// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Offline and removal of a disk at the revision the caller saw.

use axum::{
    extract::{Path, State},
    Json,
};
use crowdb_console_shared::ops::disk::{
    self,
    lifecycle::{self, DiskLifecycle, Removal},
};
use serde::Deserialize;

use super::{disk_at, failure, Failure};
use crate::state::AppState;

type DiskPath = Path<(u64, u64, String)>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Revision {
    expected_revision: String,
}

impl Revision {
    pub(super) fn parse(&self) -> Result<u64, Failure> {
        disk::revision(&self.expected_revision).map_err(failure)
    }
}

pub(crate) async fn status(
    State(state): State<AppState>,
    Path((node, group, disk)): DiskPath,
) -> Result<Json<DiskLifecycle>, Failure> {
    let (hardware, key) = disk_at(&state, node, group, &disk).await?;
    lifecycle::observe(&hardware, &key)
        .await
        .map(Json)
        .map_err(failure)
}

pub(crate) async fn offline(
    State(state): State<AppState>,
    Path((node, group, disk)): DiskPath,
    Json(body): Json<Revision>,
) -> Result<Json<DiskLifecycle>, Failure> {
    let expected = body.parse()?;
    let (hardware, key) = disk_at(&state, node, group, &disk).await?;
    lifecycle::offline(&hardware, &key, expected)
        .await
        .map(Json)
        .map_err(failure)
}

pub(crate) async fn remove(
    State(state): State<AppState>,
    Path((node, group, disk)): DiskPath,
    Json(body): Json<Revision>,
) -> Result<Json<Removal>, Failure> {
    let expected = body.parse()?;
    let (hardware, key) = disk_at(&state, node, group, &disk).await?;
    lifecycle::remove(&hardware, &key, expected)
        .await
        .map(Json)
        .map_err(failure)
}
