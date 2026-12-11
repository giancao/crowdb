// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{
    Bytes, DiskioClient, DiskioError, DiskioResult, Durability, OperationOptions, SegmentTarget, WriteMode,
    WritePayload,
};

impl DiskioClient {
    /// Write caller-owned immutable views as one exact segment-relative range.
    ///
    /// # Errors
    ///
    /// Returns a typed input, topology, backpressure, disk, durability, or
    /// ambiguous-outcome error. Larger view lists use consecutive bounded RPC
    /// frames without copying payload. Frames complete in byte order; the last
    /// request synchronizes the whole range when requested.
    pub async fn write_views(
        &self,
        target: SegmentTarget,
        offset: u64,
        data: Vec<Bytes>,
        durability: Durability,
        options: OperationOptions,
    ) -> DiskioResult<()> {
        self.check_open()?;
        let total = data.iter().try_fold(0usize, |total, view| {
            if view.is_empty() {
                return Err(DiskioError::InvalidInput("write views must be nonempty".into()));
            }
            total
                .checked_add(view.len())
                .ok_or_else(|| DiskioError::InvalidInput("write view length overflow".into()))
        })?;
        if total == 0 {
            return Err(DiskioError::InvalidInput("write data must be nonempty".into()));
        }
        target.checked_range(offset, total)?;
        let max_bytes = crate::DISKIO_DATA_CAPACITY as usize;
        let max_views = crowdb_rpc_ffi::BufferChain::maximum_views();
        if total <= max_bytes && data.len() <= max_views {
            return self
                .write_payload(
                    target,
                    offset,
                    WritePayload::Views(data.into()),
                    WriteMode::Data(durability),
                    options,
                )
                .await;
        }
        let mut position = offset;
        let mut views = data.into_iter().peekable();
        // All frames belong to one strip's disk block. Wait for each reply
        // before submitting the next frame, even at aligned boundaries: RPC
        // arrival order across connections is not guaranteed. This preserves
        // the contiguous prefix and makes final synchronization cover all data.
        // Callers may overlap independent strip blocks and different disks
        // holding the same strip's shards or mirror replicas.
        while views.peek().is_some() {
            let mut batch = Vec::new();
            let mut length = 0;
            while length < max_bytes && batch.len() < max_views {
                let Some(view) = views.peek_mut() else {
                    break;
                };
                let count = (max_bytes - length).min(view.len());
                batch.push(view.split_to(count));
                if view.is_empty() {
                    views.next();
                }
                length += count;
            }
            self.write_payload(
                target,
                position,
                WritePayload::Views(batch.into()),
                WriteMode::Data(if views.len() == 0 {
                    durability
                } else {
                    Durability::Buffered
                }),
                options,
            )
            .await?;
            position += length as u64;
        }
        Ok(())
    }
}

impl DiskioClient {
    /// Write exclusive 4 KiB-aligned allocations, omitting explicit padding from the wire.
    ///
    /// # Errors
    /// Rejects malformed extents or out-of-range writes before submitting any frame.
    pub async fn write_extents(
        &self,
        target: SegmentTarget,
        offset: u64,
        data: Vec<crate::DiskWriteView>,
        durability: Durability,
        options: OperationOptions,
    ) -> DiskioResult<()> {
        use crate::DiskWriteView::{Data, Padding};
        if !data.iter().any(|v| matches!(v, Padding(_))) {
            return self
                .write_views(
                    target,
                    offset,
                    data.into_iter().map(crate::DiskWriteView::into_bytes).collect(),
                    durability,
                    options,
                )
                .await;
        }
        self.check_open()?;
        let (zone_start, _) = target.checked_range(offset, 0)?;
        let mut total = 0usize;
        let mut after_data = false;
        for view in &data {
            total = total
                .checked_add(view.len())
                .ok_or_else(|| DiskioError::InvalidInput("physical write length overflow".into()))?;
            let end = offset
                .checked_add(total as u64)
                .ok_or_else(|| DiskioError::InvalidInput("absolute write range overflow".into()))?;
            if view.is_empty()
                || matches!(view, Padding(n) if !after_data || *n >= 32768 || end % (if *n >= 4096 { 32768 } else { 4096 }) != 0)
            {
                return Err(DiskioError::InvalidInput("invalid disk write padding".into()));
            }
            after_data = matches!(view, Data(_));
        }
        if zone_start % 4096 != 0 || total % 4096 != 0 {
            return Err(DiskioError::InvalidInput(
                "padded write must cover whole 4 KiB units".into(),
            ));
        }
        target.checked_range(offset, total)?;
        let mut data = data.into_iter().peekable();
        let mut position = offset;
        let capacity = crate::DISKIO_DATA_CAPACITY as usize;
        while data.peek().is_some() {
            let mut views = Vec::new();
            let mut padding = Vec::new();
            let mut physical = 0usize;
            let frame_capacity = capacity - (position % 32768) as usize;
            while physical < frame_capacity {
                let Some(front) = data.peek_mut() else { break };
                let count = front.len().min(frame_capacity - physical);
                match front.split_to(count) {
                    Data(bytes) => views.push(bytes),
                    Padding(n) => padding.push(crowdb_protocol::diskio_fb::FBWritePadding::new(
                        u32::try_from(physical)
                            .map_err(|_| DiskioError::InvalidInput("padding offset exceeds frame".into()))?,
                        u32::from(n),
                    )),
                }
                if front.is_empty() {
                    data.next();
                }
                physical += count;
                // Each descriptor uses eight control bytes. Leave ample room in
                // the 1 KiB RDMA control slot and split at an allocation boundary.
                if padding.len() == 64 {
                    break;
                }
            }
            if views.len() > crowdb_rpc_ffi::BufferChain::maximum_views() {
                // Highly fragmented caller buffers still form a whole aligned disk range.
                views = vec![Bytes::from(views.concat())];
            }
            let payload = if padding.is_empty() {
                WritePayload::Views(views.into())
            } else {
                WritePayload::Padded {
                    views: views.into(),
                    padding: padding.into(),
                    physical,
                }
            };
            self.write_payload(
                target,
                position,
                payload,
                WriteMode::Data(if data.peek().is_none() {
                    durability
                } else {
                    Durability::Buffered
                }),
                options,
            )
            .await?;
            position += physical as u64;
        }
        Ok(())
    }
}
