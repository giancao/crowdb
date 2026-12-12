// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Key → service-instance binding framework and strategies.

mod chunk_hash_slots;
pub use chunk_hash_slots::{ChunkHashSlotMapClient, ChunkServiceHandoffSnapshot, ChunkServiceSnapshot};
pub mod framework;
pub mod range;

pub use framework::{BindingMonitor, BindingStrategy, MonitorTickResult};
pub use range::{ChunkdbRangeBinding, RangeBindingClient, RangeRouteError};
