// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Bound storage reads and deletions use Group-0 authority instead of local drafts.

use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use crowdb_console_shared::{error::Error, ops::hardware};

use crate::{
    error::{err_400, ErrorBody},
    state::AppState,
};

fn failure(error: &Error) -> Response {
    let status = match error {
        Error::NotFound { .. } => StatusCode::NOT_FOUND,
        Error::Conflict { .. } => StatusCode::CONFLICT,
        Error::Validation { .. } => StatusCode::BAD_REQUEST,
        // What Group 0 holds of a group's membership operation does not
        // allow the request; the reason is said without the client's prefix.
        Error::KvClient(conflict @ crowdb_paxos_kv_client::Error::OperationConflict { .. }) => {
            return (
                StatusCode::CONFLICT,
                Json(ErrorBody {
                    error: conflict.to_string(),
                }),
            )
                .into_response();
        }
        _ => StatusCode::SERVICE_UNAVAILABLE,
    };
    (
        status,
        Json(ErrorBody {
            error: error.to_string(),
        }),
    )
        .into_response()
}

fn absent(kind: &str, id: &dyn std::fmt::Display) -> Response {
    failure(&Error::NotFound {
        kind: kind.into(),
        id: id.to_string(),
    })
}

pub(super) async fn read(state: &AppState, path: &str) -> Option<Response> {
    let parts: Vec<_> = path.trim_matches('/').split('/').collect();
    // `disk` is `Some(None)` for the disks of a group and `Some(Some(id))` for one of them.
    let (node, group, disk) = match parts.as_slice() {
        ["api", "nodes", node, "disk-groups"] => (node, None, None),
        ["api", "nodes", node, "disk-groups", group] => (node, Some(group), None),
        ["api", "nodes", node, "disk-groups", group, "disks"] => (node, Some(group), Some(None)),
        ["api", "nodes", node, "disk-groups", group, "disks", disk] => (node, Some(group), Some(Some(*disk))),
        _ => return None,
    };
    let invalid = if group.is_some() {
        "Invalid storage placement"
    } else {
        "Invalid node ID"
    };
    let (Ok(node), Ok(group)) = (
        node.parse::<u64>(),
        group.map(|group| group.parse::<u64>()).transpose(),
    ) else {
        return Some(err_400(invalid).into_response());
    };
    let ctx = match state.op_context().await {
        Ok(ctx) => ctx,
        Err(error) => return Some(failure(&error)),
    };
    Some(match (group, disk) {
        (None, _) => match hardware::list_disk_groups_from_group0(&ctx, node).await {
            Ok(groups) => Json(groups).into_response(),
            Err(error) => failure(&error),
        },
        (Some(group), None) => match hardware::list_disk_groups_from_group0(&ctx, node).await {
            Ok(groups) => groups.into_iter().find(|entry| entry.id == group).map_or_else(
                || absent("disk_group", &group),
                |entry| Json(entry).into_response(),
            ),
            Err(error) => failure(&error),
        },
        (Some(group), Some(disk)) => {
            match (hardware::list_disks_from_group0(&ctx, node, group).await, disk) {
                (Ok(disks), None) => Json(disks).into_response(),
                (Ok(disks), Some(id)) => disks
                    .into_iter()
                    .find(|entry| entry.disk_id == id)
                    .map_or_else(|| absent("disk", &id), |entry| Json(entry).into_response()),
                (Err(error), _) => failure(&error),
            }
        }
    })
}

pub(super) async fn delete(state: &AppState, path: &str) -> Option<Response> {
    let parts: Vec<_> = path.trim_matches('/').split('/').collect();
    let (node, group, disk) = match parts.as_slice() {
        ["api", "nodes", node] => (node, None, None),
        ["api", "nodes", node, "disk-groups", group] => (node, Some(group), None),
        ["api", "nodes", node, "disk-groups", group, "disks", disk] => (node, Some(group), Some(*disk)),
        _ => return None,
    };
    let invalid = if group.is_some() {
        "Invalid storage placement"
    } else {
        "Invalid node ID"
    };
    let (Ok(node), Ok(group)) = (
        node.parse::<u64>(),
        group.map(|group| group.parse::<u64>()).transpose(),
    ) else {
        return Some(err_400(invalid).into_response());
    };
    let ctx = match state.op_context().await {
        Ok(ctx) => ctx,
        Err(error) => return Some(failure(&error)),
    };
    let removed = match (group, disk) {
        (None, _) => hardware::remove_node_from_group0(&ctx, node).await,
        (Some(group), None) => hardware::remove_disk_group_from_group0(&ctx, node, group).await,
        (Some(group), Some(disk)) => hardware::remove_disk_from_group0(&ctx, node, group, disk)
            .await
            .map(|_| ()),
    };
    Some(match removed {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => failure(&error),
    })
}
