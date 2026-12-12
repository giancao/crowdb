// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! On a checksum mismatch spanning strips, compare each mirror's bytes to a
//! combination that passes frame verification before reporting any member.

use super::super::layout::mark_served_segments_corrupt;
use super::super::{ChunkReader, LayoutSnapshot, PartialReadResult, StripFailureObservation};
use crate::{ReadError, ReadResult};
use crowdb_protocol::chunkdb::rpc::Strip;
use crowdb_protocol::diskdb::rpc::Segment;
use crowdb_rpc_ffi::OwnedPayload;

type AlternateMirrorReads = tokio::task::JoinSet<(usize, Segment, ReadResult<OwnedPayload>)>;

struct MirrorViews {
    range: usize,
    sequence: u16,
    phys_offset: u64,
    candidates: Vec<(Segment, OwnedPayload)>,
}

impl MirrorViews {
    fn damage_in(&self, physical: &PartialReadResult) -> Option<StripFailureObservation> {
        let verified = &physical.ranges[self.range];
        let failed_segments: Vec<_> = self
            .candidates
            .iter()
            .filter(|(_, data)| data.as_ref() != verified.data.as_ref())
            .map(|(segment, _)| *segment)
            .collect();
        (!failed_segments.is_empty()).then(|| StripFailureObservation {
            strip_sequence: self.sequence,
            range_start: verified.start,
            phys_offset: self.phys_offset,
            failed_segments,
            served_segments: Vec::new(),
        })
    }
}

impl ChunkReader {
    pub(in crate::chunk::chunk_reader) async fn read_checked_range<T>(
        &self,
        layout: &LayoutSnapshot,
        range: std::ops::Range<u64>,
        valid_end: u64,
        verify: impl Fn(&PartialReadResult) -> ReadResult<T>,
    ) -> ReadResult<T> {
        let mut local = std::borrow::Cow::Borrowed(layout.chunk.as_ref());
        let mut reports = Vec::new();
        loop {
            let (physical, observations) = self
                .read_chunk_range_partial(
                    &local,
                    range.start,
                    range.end - range.start,
                    range.start,
                    valid_end,
                )
                .await?;
            if !layout.usable() {
                return Err(ReadError::LayoutExpired);
            }
            let parsed = match verify(&physical) {
                Ok(value) => {
                    if !physical.failures.is_empty() {
                        return Ok(value);
                    }
                    reports.extend(observations);
                    value
                }
                Err(error) if physical.failures.is_empty() && observations.len() > 1 => {
                    let (value, damage) = self
                        .verify_mirror_combinations(layout, physical, &observations, &verify)
                        .await?
                        .ok_or(error)?;
                    reports.extend(damage);
                    value
                }
                Err(error) => {
                    if !physical.failures.is_empty() {
                        return Err(error);
                    }
                    let suspects = mark_served_segments_corrupt(observations);
                    let mut excluded = false;
                    for suspect in &suspects {
                        if let Some(strip) = local
                            .to_mut()
                            .strips
                            .iter_mut()
                            .find(|strip| strip.strip_sequence == suspect.strip_sequence)
                        {
                            for &segment in &suspect.failed_segments {
                                if !strip.unavailable_segments.contains(&segment) {
                                    strip.unavailable_segments.push(segment);
                                    excluded = true;
                                }
                            }
                        }
                    }
                    if !excluded {
                        return Err(error);
                    }
                    reports.extend(suspects);
                    continue;
                }
            };
            if !layout.usable() {
                return Err(ReadError::LayoutExpired);
            }
            if layout.has_new_failures(&reports) {
                layout.invalidate();
                self.report_verified_failures(std::sync::Arc::clone(&layout.chunk), reports);
            }
            return Ok(parsed);
        }
    }

    fn spawn_alternate_mirror_reads(
        &self,
        layout: &LayoutSnapshot,
        physical: &PartialReadResult,
        observations: &[StripFailureObservation],
    ) -> (Vec<MirrorViews>, AlternateMirrorReads) {
        let mut parts = Vec::new();
        let mut reads = tokio::task::JoinSet::new();
        for observation in observations {
            let Some(strip) = layout
                .chunk
                .strips
                .iter()
                .find(|strip| strip.strip_sequence == observation.strip_sequence)
            else {
                continue;
            };
            let Some(Strip::MirrorStrip(mirror)) = &strip.strip else {
                continue;
            };
            let [served] = observation.served_segments.as_slice() else {
                continue;
            };
            let Ok(range) = physical
                .ranges
                .binary_search_by_key(&observation.range_start, |part| part.start)
            else {
                continue;
            };
            let fragment = &physical.ranges[range];
            let index = parts.len();
            parts.push(MirrorViews {
                range,
                sequence: strip.strip_sequence,
                phys_offset: observation.phys_offset,
                candidates: vec![(*served, fragment.data.clone())],
            });
            for &alternate in &mirror.segments {
                if alternate == *served || strip.unavailable_segments.contains(&alternate) {
                    continue;
                }
                let mut source = strip.clone();
                if let Some(Strip::MirrorStrip(one)) = &mut source.strip {
                    one.segments = vec![alternate];
                }
                let reader = self.strip_reader.clone();
                let offset = observation.phys_offset;
                let length = fragment.end - fragment.start;
                reads.spawn(async move {
                    let bytes = reader
                        .read_observed(&source, 0, offset + length, offset, length)
                        .await
                        .result;
                    (index, alternate, bytes)
                });
            }
        }
        (parts, reads)
    }

    async fn verify_mirror_combinations<T>(
        &self,
        layout: &LayoutSnapshot,
        mut physical: PartialReadResult,
        observations: &[StripFailureObservation],
        verify: &impl Fn(&PartialReadResult) -> ReadResult<T>,
    ) -> ReadResult<Option<(T, Vec<StripFailureObservation>)>> {
        let (mut parts, mut reads) = self.spawn_alternate_mirror_reads(layout, &physical, observations);
        while let Some(reply) = tokio::time::timeout_at(layout.deadline.into(), reads.join_next())
            .await
            .map_err(|_| ReadError::LayoutExpired)?
        {
            let (index, segment, bytes) = reply.map_err(|error| ReadError::DiskIo(error.to_string()))?;
            let bytes = match bytes {
                Ok(bytes) => bytes,
                Err(error @ ReadError::Interrupted(_)) => return Err(error),
                Err(_) => continue,
            };
            let different = !parts[index]
                .candidates
                .iter()
                .any(|(_, data)| data.as_ref() == bytes.as_ref());
            parts[index].candidates.push((segment, bytes));
            if !different {
                continue;
            }
            let mut choice = vec![0; parts.len()];
            choice[index] = parts[index].candidates.len() - 1;
            loop {
                if !layout.usable() {
                    return Err(ReadError::LayoutExpired);
                }
                for (part, &candidate) in parts.iter().zip(&choice) {
                    physical.ranges[part.range].data = part.candidates[candidate].1.clone();
                }
                if let Ok(parsed) = verify(&physical) {
                    let damage = parts
                        .iter()
                        .filter_map(|part| part.damage_in(&physical))
                        .collect();
                    return Ok(Some((parsed, damage)));
                }
                let Some(next) =
                    (0..parts.len()).find(|&i| i != index && choice[i] + 1 < parts[i].candidates.len())
                else {
                    break;
                };
                for (i, slot) in choice[..next].iter_mut().enumerate() {
                    if i != index {
                        *slot = 0;
                    }
                }
                choice[next] += 1;
            }
        }
        Ok(None)
    }
}
