// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{
    super::{operation, read_body, ApiError, ApiResult, DatasetHttpService},
    query::Query,
    split_models::decimal,
    split_requests,
};
use crowdb_access_dataset::DatasetIdentity;
use hyper::{body::Incoming, Method, Request};
impl DatasetHttpService {
    pub(super) async fn v2_compositions(
        &self,
        identity: &DatasetIdentity,
        tail: &[&str],
        request: Request<Incoming>,
    ) -> ApiResult {
        Query::parse(request.uri().query(), &[])?;
        if tail == ["compositions"] && matches!(*request.method(), Method::PUT | Method::POST) {
            return Err(ApiError::unsupported());
        }
        let ["compositions", id, rest @ ..] = tail else {
            return Err(ApiError::not_found());
        };
        operation(id)?;
        if request.method() == Method::PUT || request.method() == Method::POST {
            return Err(ApiError::unsupported());
        }
        self.reads.authority().get_dataset(identity).await?;
        self.uploads.as_ref().ok_or_else(ApiError::unsupported)?;
        match (request.method().clone(), rest) {
            (Method::GET, []) => {
                read_body(request, false).await?;
                Err(ApiError::not_found())
            }
            (Method::DELETE, []) => {
                let input: split_requests::Prepare = read_json(request).await?;
                decimal(&input.expected_revision)?;
                Err(ApiError::not_found())
            }
            _ => Err(ApiError::not_found()),
        }
    }
}

async fn read_json<T: serde::de::DeserializeOwned>(request: Request<Incoming>) -> Result<T, ApiError> {
    let bytes = super::super::read_body_limit(request, true, 1024 * 1024).await?;
    serde_json::from_slice(&bytes).map_err(|_| ApiError::invalid())
}
