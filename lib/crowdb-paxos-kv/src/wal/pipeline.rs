// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! `WalPipeline` — single-disk WAL pipeline state.
//!
//! Each pipeline owns one active (unsealed) segment on one disk. The
//! `WalEngine` holds a vector of pipelines and distributes records across
//! them via slot affinity.
//!
//! The pipeline is a thin handle: it holds the command channel sender to
//! the dedicated writer task. The writer task owns the `WalSegment`
//! exclusively.

use std::path::PathBuf;
use std::sync::Arc;

use arc_swap::ArcSwapOption;
use tokio::sync::mpsc;

use super::scan::ActiveTail;

use super::pipeline_backend::WalPipelineBackend;
use super::pipeline_writer::WriterCommand;

pub(crate) struct WalPipeline {
    pub(super) pipeline_path: PathBuf,
    pub(super) backend: WalPipelineBackend,
    /// Command channel to the dedicated writer task.
    pub(super) writer_tx: mpsc::UnboundedSender<WriterCommand>,
    /// The written part of the writer's active segment, for readers of
    /// history. `None` before the first batch.
    pub(super) active_tail: Arc<ArcSwapOption<ActiveTail>>,
}
