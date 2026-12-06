// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Typed deployment identity and local service lifecycle.

pub(crate) mod access;
pub(crate) mod defaults;
pub(crate) mod dependencies;
mod deployment;
#[cfg(feature = "test-util")]
pub use deployment::generated_configuration_for_tests;
mod lifecycle;
pub(crate) mod observation;
mod operation;
pub(crate) use operation::Operation;
pub(crate) mod remote;
pub(crate) mod rpc_health;

pub(crate) fn routes() -> axum::Router<crate::state::AppState> {
    use axum::routing::{delete, get, post};
    axum::Router::new()
        .route("/api/deployment-defaults", get(defaults::get))
        .route("/api/chunk-storage-readiness", get(dependencies::storage))
        .route("/api/nodes/:id/services/deploy", post(deployment::deploy))
        .route(
            "/api/nodes/:id/setup/prepare-service",
            post(deployment::planned::prepare),
        )
        .route("/api/services/:id/restart", post(lifecycle::restart))
        .route("/api/services/:id/stop", post(lifecycle::stop))
        .route("/api/services/:id", delete(lifecycle::delete))
}

pub(crate) type Failure = (axum::http::StatusCode, axum::Json<crate::error::ErrorBody>);
