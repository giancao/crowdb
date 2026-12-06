// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_protocol::frame::{FrameScanConfig, FrameScanMode};
use std::sync::Arc;
use tokio::{task::JoinSet, time::Instant};

use super::{
    observe_frame_prefix, FrameObservation, FrameObservationError, FrameObservationResult, FrameWindowReader,
    MAX_FRAME_OBSERVATION_REPLICAS,
};

#[derive(Debug)]
pub struct FrameReplicaSelection {
    selected_index: usize,
    selected: FrameObservation,
    valid_ends: Vec<(usize, u64)>,
    invalid_prefixes: Vec<usize>,
    failures: Vec<String>,
}

impl FrameReplicaSelection {
    #[must_use]
    pub const fn selected_index(&self) -> usize {
        self.selected_index
    }
    #[must_use]
    pub const fn observation(&self) -> &FrameObservation {
        &self.selected
    }
    #[must_use]
    pub fn healthy_replicas(&self) -> usize {
        self.valid_ends.len()
    }
    #[must_use]
    pub fn valid_ends(&self) -> &[(usize, u64)] {
        &self.valid_ends
    }
    #[must_use]
    pub fn invalid_prefixes(&self) -> &[usize] {
        &self.invalid_prefixes
    }
    #[must_use]
    pub fn failures(&self) -> &[String] {
        &self.failures
    }
}

/// Observes available replicas concurrently, discards incomplete/failed
/// observations, and verifies agreement over their shared complete prefixes.
/// The first half of the remaining budget bounds observation; comparison ends
/// after three quarters, reserving the rest for replay under the same deadline.
pub async fn select_frame_prefix(
    readers: &[Arc<dyn FrameWindowReader>],
    config: FrameScanConfig,
    window_bytes: u32,
    deadline: Instant,
) -> FrameObservationResult<FrameReplicaSelection> {
    if readers.is_empty() || readers.len() > MAX_FRAME_OBSERVATION_REPLICAS {
        return Err(FrameObservationError::InvalidRequest);
    }
    let start = Instant::now();
    if start >= deadline {
        return Err(FrameObservationError::DeadlineExpired);
    }
    let remaining = deadline - start;
    let observation_deadline = start + remaining / 2;
    let comparison_deadline = deadline - remaining / 4;
    let mut tasks = JoinSet::new();
    for (index, reader) in readers.iter().enumerate() {
        let reader = Arc::clone(reader);
        tasks.spawn(async move {
            (
                index,
                observe_frame_prefix(reader.as_ref(), config, window_bytes, observation_deadline).await,
            )
        });
    }
    let mut healthy = Vec::new();
    let mut invalid_prefixes = Vec::new();
    let mut failures = Vec::new();
    while let Some(result) = tasks.join_next().await {
        let (index, observation) = result.map_err(|error| FrameObservationError::Task(error.to_string()))?;
        match observation {
            Ok(observation) => healthy.push((index, observation)),
            Err(error) => {
                if matches!(error, FrameObservationError::InvalidPrefix(_)) {
                    invalid_prefixes.push(index);
                }
                failures.push(format!("replica {index}: {error}"));
            }
        }
    }
    healthy.sort_unstable_by_key(|(index, observation)| (observation.summary.physical_end, *index));
    let rejected = compare_prefixes(readers, &healthy, comparison_deadline).await?;
    healthy.retain(|(index, _)| !rejected.iter().any(|(failed, _)| failed == index));
    failures.extend(rejected.into_iter().map(|(_, error)| error));
    let selected = match config.mode {
        FrameScanMode::Grouped => healthy.first(),
        FrameScanMode::Ordinary => healthy
            .iter()
            .max_by_key(|(index, observation)| (observation.summary.physical_end, std::cmp::Reverse(*index))),
    };
    let Some(&(selected_index, selected)) = selected else {
        return Err(FrameObservationError::NoHealthyReplica { failures });
    };
    Ok(FrameReplicaSelection {
        selected_index,
        invalid_prefixes,
        selected,
        valid_ends: healthy
            .into_iter()
            .map(|(index, observation)| (index, observation.summary.physical_end))
            .collect(),
        failures,
    })
}

async fn compare_prefixes(
    readers: &[Arc<dyn FrameWindowReader>],
    healthy: &[(usize, FrameObservation)],
    deadline: Instant,
) -> FrameObservationResult<Vec<(usize, String)>> {
    let mut tasks = JoinSet::new();
    for (position, &(index, observation)) in healthy.iter().enumerate() {
        let mut previous = None;
        for &(short_index, short) in &healthy[..position] {
            let end = short.summary.physical_end;
            if end == observation.summary.physical_end {
                check_match(short_index, short, index, observation)?;
            } else if previous != Some(end) && end > short.config.physical_start {
                let reader = Arc::clone(&readers[index]);
                let mut config = observation.config;
                config.physical_limit = end;
                config.required_end = end;
                tasks.spawn(async move {
                    let result =
                        observe_frame_prefix(reader.as_ref(), config, observation.window_bytes, deadline)
                            .await;
                    (short_index, short, index, result)
                });
            }
            previous = Some(end);
        }
    }
    let mut failures = Vec::new();
    while let Some(result) = tasks.join_next().await {
        let (short_index, short, index, observed) =
            result.map_err(|error| FrameObservationError::Task(error.to_string()))?;
        match observed {
            Ok(actual) => check_match(short_index, short, index, actual)?,
            Err(error) => failures.push((index, format!("replica {index} comparison: {error}"))),
        }
    }
    Ok(failures)
}

fn check_match(
    first: usize,
    expected: FrameObservation,
    second: usize,
    actual: FrameObservation,
) -> FrameObservationResult<()> {
    if expected.summary.digest != actual.summary.digest
        || expected.summary.logical_end != actual.summary.logical_end
    {
        return Err(FrameObservationError::ConflictingPrefixes {
            first,
            second,
            physical_end: expected.summary.physical_end,
        });
    }
    Ok(())
}
