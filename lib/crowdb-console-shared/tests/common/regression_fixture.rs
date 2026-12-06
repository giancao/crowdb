// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The test-owned environment of the regression measurement scripts: services in
//! containers of the node image, with the Group 0 preparation they need.

mod regression;

#[tokio::main]
async fn main() -> regression::TestResult<()> {
    regression::run().await
}
