// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Startup policy is durable and never inferred from discovered node count.

mod policy;
pub use policy::{
    accept_node_policy, accept_node_policy_with_port_offset, read_node_policy,
    resolve_node_policy_with_port_offset,
};
