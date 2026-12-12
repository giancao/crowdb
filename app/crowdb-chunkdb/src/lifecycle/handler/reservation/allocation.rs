// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{
    assign_strip_offsets, init_strip_bitmaps, reservation_usage, validate_chunk_fence,
    validate_chunk_identity, validate_existing_group, validate_reserve_spec, writer_lease_deadline, ChunkId,
    ChunkState, ChunkStrip, LifecycleError, LifecycleHandler, PendingReservation, ReservationFence,
    ReservationMutation, ReservationPermit, ReserveGroupSpec, Segment, StripAllocType, StripBatchSpec,
    StripReservationGroup, StripReservationState,
};

impl LifecycleHandler {
    async fn allocate_reservation_resources(
        &self,
        chunk_id: &ChunkId,
        start_sequence: u16,
        spec: ReserveGroupSpec,
    ) -> Result<(Vec<ChunkStrip>, Vec<Segment>, Vec<u32>, ReservationPermit), LifecycleError> {
        let snap = self.topology.snapshot();
        let usage = reservation_usage(spec, snap.unit_size_bytes());
        let permit = self
            .reservation_admission
            .try_acquire(usage.0, usage.1)
            .ok_or(LifecycleError::ReservationLimit)?;
        if spec.conversion_data_num != 0 || spec.conversion_code_num != 0 {
            if spec.strip_count != spec.conversion_data_num || spec.conversion_code_num == 0 {
                return Err(LifecycleError::InvalidRequest(
                    "conversion reservation geometry must match its data width".into(),
                ));
            }
            let allocation = self
                .allocator
                .allocate_conversion_group(
                    &snap,
                    chunk_id,
                    spec.strip_size,
                    start_sequence,
                    spec.conversion_data_num as usize,
                    spec.conversion_code_num as usize,
                    spec.copy_count as usize,
                    &self.placement_constraints(),
                )
                .await?;
            return Ok((
                allocation.mirrors,
                allocation.parity_segments,
                allocation.preferred_survivors,
                permit,
            ));
        }
        let strips = self
            .allocator
            .allocate_strips(
                &snap,
                chunk_id,
                StripBatchSpec {
                    strip_type: StripAllocType::Mirror {
                        copy_count: spec.copy_count as usize,
                    },
                    unit_count: spec.strip_size,
                    start_sequence,
                    strip_count: spec.strip_count,
                },
                &self.placement_constraints(),
            )
            .await?;
        Ok((strips, Vec::new(), Vec::new(), permit))
    }

    pub async fn reserve_strip_group(
        &self,
        chunk_id: &ChunkId,
        group_id: &ChunkId,
        fence: ReservationFence,
        spec: ReserveGroupSpec,
    ) -> Result<ReservationMutation, LifecycleError> {
        let capacity_kb = spec
            .strip_size
            .checked_mul(self.topology.snapshot().unit_size_bytes() / 1024)
            .ok_or_else(|| LifecycleError::InvalidRequest("reservation capacity overflows".into()))?;
        self.validate_strip_layout(
            super::super::ProtoStripType::Mirror,
            spec.conversion_data_num,
            spec.conversion_code_num,
            spec.copy_count,
            capacity_kb,
        )?;
        self.check_range(chunk_id)?;
        validate_reserve_spec(fence, spec)?;
        let guard = self.acquire_reservation_guard(chunk_id).await?;
        let chunk = guard
            .chunk()
            .unwrap_or_else(|| unreachable!("acquire guarantees chunk on Ok"))
            .clone();
        ChunkState::from_proto(chunk.state).check_can_append()?;
        validate_chunk_identity(&chunk, fence.writer_epoch)?;
        if attached_group(&chunk, spec) {
            self.active_layout_deadline(&chunk).await?;
        }
        if let Some(existing) = self.store.get_reservation_group(chunk_id, group_id).await? {
            validate_existing_group(&existing, chunk_id, group_id, fence, spec)?;
            return Ok(ReservationMutation {
                chunk,
                group: Some(existing),
            });
        }
        if spec.reservation_offset_kb.is_none() {
            validate_chunk_fence(&chunk, fence)?;
        } else if fence.expected_modify_ts > chunk.modify_ts {
            return Err(LifecycleError::StateConflict);
        }
        let offset = spec.reservation_offset_kb.unwrap_or(chunk.capacity);
        let new_end_kb = capacity_kb
            .checked_mul(spec.strip_count)
            .and_then(|size| offset.checked_add(size))
            .ok_or_else(|| LifecycleError::InvalidRequest("reservation capacity overflows".into()))?;
        if crowdb_protocol::chunkdb::rpc::ChunkType::try_from(chunk.chunk_type)
            .is_ok_and(crowdb_protocol::chunkdb::rpc::ChunkType::is_shared_object)
            && chunk.bitmap_unit_bytes != 0
            && new_end_kb > crowdb_protocol::chunk_bitmap::max_shared_chunk_kb(chunk.bitmap_unit_bytes)
        {
            return Err(LifecycleError::InvalidRequest(
                "shared chunk reservation exceeds bitmap unit limit".into(),
            ));
        }
        if offset < chunk.capacity {
            return Err(LifecycleError::InvalidRequest(
                "reservation append offset precedes readable capacity".into(),
            ));
        }
        let start_sequence = chunk.next_strip_sequence;
        let next_sequence = crate::allocator::strip_sequences(start_sequence, spec.strip_count)?.end;
        drop(guard);
        let resources = self
            .allocate_reservation_resources(chunk_id, start_sequence, spec)
            .await?;
        self.publish_new_group(
            chunk_id,
            group_id,
            fence,
            spec,
            (start_sequence, next_sequence, offset),
            resources,
        )
        .await
    }

    async fn publish_new_group(
        &self,
        chunk_id: &ChunkId,
        group_id: &ChunkId,
        fence: ReservationFence,
        spec: ReserveGroupSpec,
        placement: (u16, u16, u32),
        resources: (Vec<ChunkStrip>, Vec<Segment>, Vec<u32>, ReservationPermit),
    ) -> Result<ReservationMutation, LifecycleError> {
        let (start_sequence, next_sequence, offset) = placement;
        let (mut strips, parity_segments, preferred_survivors, permit) = resources;
        let publication = async {
            let guard = self.acquire_reservation_guard(chunk_id).await?;
            let current = guard.chunk().expect("acquire guarantees a chunk");
            ChunkState::from_proto(current.state).check_can_append()?;
            validate_chunk_identity(current, fence.writer_epoch)?;
            if current.next_strip_sequence != start_sequence
                || current.capacity > offset
                || (spec.conversion_data_num != 0 && current.capacity != offset)
            {
                return Err(LifecycleError::StateConflict);
            }
            let deadline = if attached_group(current, spec) {
                self.active_layout_deadline(current).await?
            } else {
                writer_lease_deadline(super::super::unix_time_ms(), fence.writer_epoch, fence.lease_ms)
            };
            Ok((guard, deadline))
        }
        .await;
        let (mut guard, deadline) = match publication {
            Ok(guard_and_deadline) => guard_and_deadline,
            Err(error) => {
                if let Err(cleanup) = self
                    .allocator
                    .rollback_conversion_group(&strips, &parity_segments)
                    .await
                {
                    permit.retain();
                    return Err(cleanup.into());
                }
                return Err(error);
            }
        };
        let mut chunk = guard.chunk().expect("publication acquired a chunk").clone();
        assign_strip_offsets(&mut strips, offset);
        if let Err(error) = init_strip_bitmaps(&mut strips, chunk.bitmap_unit_bytes) {
            if let Err(cleanup) = self
                .allocator
                .rollback_conversion_group(&strips, &parity_segments)
                .await
            {
                permit.retain();
                return Err(cleanup.into());
            }
            return Err(error);
        }
        let now_ms = super::super::unix_time_ms();
        let mut group = StripReservationGroup {
            group_id: Some(*group_id),
            chunk_id: Some(*chunk_id),
            writer_epoch: fence.writer_epoch,
            lease_generation: fence.lease_generation,
            lease_deadline_ms: deadline,
            placement_epoch: now_ms,
            states: vec![StripReservationState::Reserved as i32; strips.len()],
            strips,
            parity_segments,
            preferred_survivors,
            data_num: spec.conversion_data_num,
            code_num: spec.conversion_code_num,
            planned_cursors: vec![0; spec.strip_count as usize],
            planned_closed_sequences: vec![u16::MAX; spec.strip_count as usize],
        };
        let attached = attached_group(&chunk, spec);
        if attached {
            attach_mirrors(&mut chunk, &mut group)?;
        }
        chunk.next_strip_sequence = next_sequence;
        chunk.modify_ts = chunk.modify_ts.saturating_add(1);
        if !attached {
            chunk.writer_lease_deadline_ms = group.lease_deadline_ms;
        }
        let mutation = self
            .persist_new_reservation(
                chunk_id,
                group_id,
                fence,
                spec,
                PendingReservation { chunk, group, permit },
            )
            .await
            .map_err(|error| {
                guard.invalidate();
                error
            })?;
        if attached {
            let group = mutation.group.as_ref().expect("published conversion group");
            self.release_reserved_strip_usage(&group.strips);
            self.commit_strip_segments_background(group.strips.clone());
        }
        guard.refresh(mutation.chunk.clone());
        Ok(mutation)
    }
}

fn attached_group(chunk: &super::Chunk, spec: ReserveGroupSpec) -> bool {
    spec.conversion_data_num > 0
        && crowdb_protocol::chunkdb::rpc::ChunkType::try_from(chunk.chunk_type)
            .is_ok_and(crowdb_protocol::chunkdb::rpc::ChunkType::is_shared_object)
}

fn attach_mirrors(chunk: &mut super::Chunk, group: &mut StripReservationGroup) -> Result<(), LifecycleError> {
    group.states.fill(StripReservationState::Confirmed as i32);
    chunk.strips.extend_from_slice(&group.strips);
    let last = group.strips.last().expect("nonempty group");
    chunk.capacity = last
        .chunk_offset
        .checked_add(last.capacity)
        .ok_or(LifecycleError::StateConflict)?;
    Ok(())
}
