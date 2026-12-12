// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Timing of backend observation work and cached evidence.

use serde::{Deserialize, Deserializer};
use std::{num::NonZeroU64, time::Duration};

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ObservationConfig {
    pub(crate) route_refresh_interval_ms: NonZeroU64,
    #[serde(rename = "discovery_cache_ttl_ms", deserialize_with = "milliseconds")]
    pub(crate) discovery_cache_ttl: Duration,
    #[serde(rename = "sample_interval_ms", deserialize_with = "milliseconds")]
    pub(crate) sample_interval: Duration,
    #[serde(rename = "max_age_ms", deserialize_with = "milliseconds")]
    pub(crate) max_age: Duration,
    #[serde(rename = "reconcile_interval_ms", deserialize_with = "milliseconds")]
    pub(crate) reconcile_interval: Duration,
}

impl Default for ObservationConfig {
    fn default() -> Self {
        Self {
            route_refresh_interval_ms: crowdb_common::config::default_route_refresh_interval_ms(),
            discovery_cache_ttl: Duration::from_secs(10),
            sample_interval: Duration::from_secs(1),
            max_age: Duration::from_secs(3),
            reconcile_interval: Duration::from_millis(100),
        }
    }
}

fn milliseconds<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
    NonZeroU64::deserialize(deserializer).map(|value| Duration::from_millis(value.get()))
}
