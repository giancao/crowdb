// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Public browser polling policy supplied by the Web process.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct BrowserConfig {
    pub topology_poll_ms: u32,
    pub capacity_poll_ms: u32,
    pub inactive_poll_ms: u32,
}

impl Default for BrowserConfig {
    fn default() -> Self {
        Self {
            topology_poll_ms: 10_000,
            capacity_poll_ms: 10_000,
            inactive_poll_ms: 30_000,
        }
    }
}

impl BrowserConfig {
    /// Browser timers accept a positive signed 32-bit millisecond delay.
    #[must_use]
    pub fn valid(&self) -> bool {
        [
            self.topology_poll_ms,
            self.capacity_poll_ms,
            self.inactive_poll_ms,
        ]
        .into_iter()
        .all(|delay| (1..=i32::MAX as u32).contains(&delay))
    }
}
