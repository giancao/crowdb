// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use axum::{
    extract::{Path, State},
    Json,
};
use serde_json::Value;

use super::Failure;
use crate::state::AppState;

#[derive(Clone, Copy)]
enum Action {
    Restart,
    Stop,
    Delete,
}

pub(super) async fn restart(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, Failure> {
    act(state, id, Action::Restart).await
}
pub(super) async fn stop(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, Failure> {
    act(state, id, Action::Stop).await
}
pub(super) async fn delete(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, Failure> {
    act(state, id, Action::Delete).await
}

async fn act(state: AppState, id: String, action: Action) -> Result<Json<Value>, Failure> {
    super::remote::act(
        &state,
        &id,
        match action {
            Action::Restart => crowdb_protocol::mgmt::node::NodeServiceAction::Restart,
            Action::Stop => crowdb_protocol::mgmt::node::NodeServiceAction::Stop,
            Action::Delete => crowdb_protocol::mgmt::node::NodeServiceAction::Delete,
        },
    )
    .await
}
