// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Logical location resolution and protected physical reads.

use super::layout::{
    failure_operation_id, segment_identity, strip_end, strip_logical_bounds, strip_read_parts,
    validate_strip_layout, StripFailureObservation,
};
use super::{ChunkReader, FailedReadRange, LayoutSnapshot, PartialReadResult, ReadRangeData, KIB};
use crate::{ChunkAllocator, ReadError, ReadResult};
use crowdb_protocol::chunkdb::rpc::{
    AdHocEcRecoveryDisposition, AdHocEcRecoveryRequest, Chunk, ChunkState, Location,
};
use std::time::Instant;

impl ChunkReader {
    pub(super) async fn read_location_partial(
        &self,
        location: &Location,
        local_start: u64,
        length: u64,
        logical_start: u64,
    ) -> ReadResult<PartialReadResult> {
        self.read_location_partial_cached(location, local_start, length, logical_start, None)
            .await
    }

    pub(super) async fn read_location_partial_cached(
        &self,
        location: &Location,
        local_start: u64,
        length: u64,
        logical_start: u64,
        mut first_layout: Option<LayoutSnapshot>,
    ) -> ReadResult<PartialReadResult> {
        if location.length != location.logical_length {
            return self
                .read_framed_location(location, local_start, length, logical_start, first_layout)
                .await;
        }
        let chunk_id = location
            .chunk_id
            .ok_or_else(|| ReadError::InvalidLocations("location has no chunk ID".into()))?;
        let physical_start = location
            .offset
            .checked_add(local_start)
            .ok_or_else(|| ReadError::InvalidLocations("location physical offset overflows".into()))?;
        for _ in 0..self.policy.max_layout_retries {
            let layout = match first_layout.take().filter(LayoutSnapshot::usable) {
                Some(layout) => layout,
                None => self.query_layout(chunk_id).await?,
            };
            let (partial, observations) = self
                .read_chunk_range_partial(
                    &layout.chunk,
                    physical_start,
                    length,
                    logical_start,
                    layout.chunk.acknowledged_cursor,
                )
                .await?;
            if Instant::now() >= layout.deadline {
                layout.invalidate();
                continue;
            }
            if observations
                .iter()
                .any(|observation| !observation.failed_segments.is_empty())
            {
                layout.invalidate();
                let mut chunk = (*layout.chunk).clone();
                if self
                    .mark_observed_failures(&mut chunk, observations)
                    .await
                    .is_err()
                {
                    continue;
                }
            }
            if Instant::now() < layout.deadline {
                return Ok(partial);
            }
        }
        Err(ReadError::LayoutExpired)
    }

    pub(super) async fn read_chunk_range_partial(
        &self,
        chunk: &Chunk,
        start: u64,
        length: u64,
        logical_start: u64,
        valid_end: u64,
    ) -> ReadResult<(PartialReadResult, Vec<StripFailureObservation>)> {
        let started = Instant::now();
        let result = self
            .read_chunk_range_partial_inner(chunk, start, length, logical_start, valid_end)
            .await;
        self.flow_metrics
            .chunk_read_wait_ns
            .inc_by(u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX));
        result
    }

    pub(super) async fn read_chunk_range_partial_inner(
        &self,
        chunk: &Chunk,
        start: u64,
        length: u64,
        logical_start: u64,
        valid_end: u64,
    ) -> ReadResult<(PartialReadResult, Vec<StripFailureObservation>)> {
        if chunk.state == ChunkState::Deleted as i32 {
            let id = chunk.id.unwrap_or_default();
            return Err(ReadError::ChunkDeleted(format!("{}:{}", id.high, id.low)));
        }
        validate_strip_layout(chunk)?;
        let end = start
            .checked_add(length)
            .ok_or_else(|| ReadError::InvalidLocations("chunk read end overflows".into()))?;
        let unit_bytes = chunk.bitmap_unit_bytes;
        let first = chunk
            .strips
            .partition_point(|strip| strip_end(strip, unit_bytes).is_ok_and(|strip_end| strip_end <= start));
        let mut cursor = start;
        let mut partial = PartialReadResult::default();
        let mut observations = Vec::new();
        for strip in &chunk.strips[first..] {
            let (strip_start, strip_logical_end) = strip_logical_bounds(strip, unit_bytes)?;
            if strip_start >= end {
                break;
            }
            if strip_start > cursor {
                return Err(ReadError::InvalidLocations(format!(
                    "chunk layout has a gap at byte {cursor}"
                )));
            }
            let overlap_end = end.min(strip_logical_end);
            if overlap_end <= cursor {
                continue;
            }
            let (phys_start, phys_end) = crowdb_protocol::chunk_bitmap::logical_range_to_physical(
                strip,
                unit_bytes,
                cursor,
                overlap_end,
            )
            .ok_or_else(|| {
                ReadError::InvalidLocations(format!(
                    "chunk range [{cursor}, {overlap_end}) hits a retired hole in compacted strip {}",
                    strip.strip_sequence
                ))
            })?;
            let durable_bytes = if crowdb_protocol::chunk_bitmap::is_compacted(strip) {
                u64::from(strip.sealed_length) * KIB
            } else {
                let acknowledged = valid_end.saturating_sub(strip_start);
                acknowledged.min(u64::from(strip.capacity) * KIB)
            };
            for (part_phys_start, part_phys_end) in strip_read_parts(strip, phys_start, phys_end)? {
                let part_logical_start = cursor + (part_phys_start - phys_start);
                let range_start = logical_start + (part_logical_start - start);
                let range_end = range_start + (part_phys_end - part_phys_start);
                let read_started = Instant::now();
                let observed = self
                    .strip_reader
                    .read_observed(
                        strip,
                        chunk.modify_ts,
                        durable_bytes,
                        part_phys_start,
                        part_phys_end - part_phys_start,
                    )
                    .await;
                self.flow_metrics
                    .strip_read_wait_ns
                    .inc_by(u64::try_from(read_started.elapsed().as_nanos()).unwrap_or(u64::MAX));
                if !observed.failed_segments.is_empty() || !observed.served_segments.is_empty() {
                    observations.push(StripFailureObservation {
                        strip_sequence: strip.strip_sequence,
                        range_start,
                        phys_offset: part_phys_start,
                        failed_segments: observed.failed_segments,
                        served_segments: observed.served_segments,
                    });
                }
                match observed.result {
                    Ok(data) => partial.ranges.push(ReadRangeData {
                        start: range_start,
                        end: range_end,
                        data,
                    }),
                    Err(error @ ReadError::Interrupted(_)) => return Err(error),
                    Err(error) => partial.failures.push(FailedReadRange {
                        start: range_start,
                        end: range_end,
                        error,
                    }),
                }
            }
            cursor = overlap_end;
        }
        if cursor != end {
            return Err(ReadError::InvalidLocations(format!(
                "chunk layout ends at byte {cursor}, requested {end}"
            )));
        }
        Ok((partial, observations))
    }

    pub(super) fn report_verified_failures(
        &self,
        layout: std::sync::Arc<Chunk>,
        observations: Vec<StripFailureObservation>,
    ) {
        let reader = self.clone();
        tokio::spawn(async move {
            let mut current = (*layout).clone();
            if let Err(error) = reader.mark_observed_failures(&mut current, observations).await {
                tracing::warn!(chunk_id = ?layout.id, %error, "verified corrupt segment report failed");
            }
        });
    }

    pub(super) async fn mark_observed_failures(
        &self,
        chunk: &mut Chunk,
        observations: Vec<StripFailureObservation>,
    ) -> ReadResult<()> {
        let chunk_id = chunk
            .id
            .ok_or_else(|| ReadError::InvalidLocations("chunk has no ID".into()))?;
        for observation in observations {
            for segment in observation.failed_segments {
                for attempt in 0..self.policy.max_layout_retries.max(1) {
                    let Some(strip) = chunk.strips.iter().find(|strip| match &strip.strip {
                        Some(crowdb_protocol::chunkdb::rpc::Strip::MirrorStrip(body)) => {
                            body.segments.contains(&segment)
                        }
                        Some(crowdb_protocol::chunkdb::rpc::Strip::EcStrip(body)) => {
                            body.segments.contains(&segment)
                        }
                        None => false,
                    }) else {
                        break;
                    };
                    let mut replacement = strip.clone();
                    if !replacement.unavailable_segments.contains(&segment) {
                        replacement.unavailable_segments.push(segment);
                    }
                    replacement.unavailable_segments.sort_by_key(segment_identity);
                    let response = self
                        .chunkdb
                        .ad_hoc_ec_recovery(AdHocEcRecoveryRequest {
                            version: 1,
                            chunk_id: Some(chunk_id),
                            expected_modify_ts: chunk.modify_ts,
                            strip_sequence: strip.strip_sequence,
                            failed_segment: Some(segment),
                            operation_id: Some(failure_operation_id(chunk_id, &replacement)),
                            request_full_block: false,
                        })
                        .await;
                    match response {
                        Ok(reply)
                            if matches!(
                                reply.disposition,
                                AdHocEcRecoveryDisposition::Marked | AdHocEcRecoveryDisposition::Healed
                            ) =>
                        {
                            break
                        }
                        Ok(reply) if reply.disposition != AdHocEcRecoveryDisposition::Stale => {
                            return Err(ReadError::Metadata(format!(
                                "corrupt segment report was {:?}",
                                reply.disposition
                            )));
                        }
                        response if attempt + 1 == self.policy.max_layout_retries.max(1) => {
                            return Err(ReadError::Metadata(format!(
                                "corrupt segment report failed: {response:?}"
                            )));
                        }
                        _ => {}
                    }
                    *chunk = self
                        .query_chunk_timed(chunk_id)
                        .await
                        .map_err(|error| ReadError::Metadata(error.to_string()))?
                        .chunk
                        .ok_or_else(|| ReadError::Metadata("corrupt report returned no chunk".into()))?;
                }
            }
        }
        Ok(())
    }
}
