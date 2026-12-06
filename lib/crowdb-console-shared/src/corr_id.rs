// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The correlation id of an operation, carried on its outbound requests.

pub use crowdb_paxos_kv_client::corr_id::{current_or_new, generate, scope, HEADER};
