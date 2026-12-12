// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Durable physical relocation primitives and the paced rebalance planner.

pub mod planner;
pub mod relocation;

pub use planner::{
    improves_spread, select_pair, threshold_spread, utilization_spread, DiskLoad, RebalanceClock,
    RebalanceGroupState, RebalancePlannerTask, RebalanceZonePacer, UTILIZATION_SCALE,
};
pub use relocation::{
    DiskioRelocationIo, RelocationIo, RelocationOwner, RelocationSourceFree, RelocationWorker,
    RelocationWorkerError,
};
