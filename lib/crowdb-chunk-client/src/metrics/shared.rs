// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{Arc, Counter};

#[derive(Debug)]
pub(super) struct SharedClassMetrics {
    objects: Arc<Counter>,
    encoded_bytes: Arc<Counter>,
    padding_bytes: Arc<Counter>,
}

/// One logical copy of successfully written Shared objects in this bitmap class.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct SharedClassMetricsSnapshot {
    pub objects: u64,
    pub encoded_bytes: u64,
    pub padding_bytes: u64,
}

impl SharedClassMetrics {
    pub(super) fn new(class: &str, mut counter: impl FnMut(String) -> Arc<Counter>) -> Self {
        let mut metric = |field| counter(format!("chunkio.small_write.{class}.{field}.c"));
        Self {
            objects: metric("objects"),
            encoded_bytes: metric("encoded_bytes"),
            padding_bytes: metric("padding_bytes"),
        }
    }

    pub(super) fn record(&self, objects: u64, encoded: u64, padding: u64) {
        self.objects.inc_by(objects);
        self.encoded_bytes.inc_by(encoded);
        self.padding_bytes.inc_by(padding);
    }

    pub(super) fn snapshot(&self) -> SharedClassMetricsSnapshot {
        SharedClassMetricsSnapshot {
            objects: self.objects.snapshot().total,
            encoded_bytes: self.encoded_bytes.snapshot().total,
            padding_bytes: self.padding_bytes.snapshot().total,
        }
    }
}
