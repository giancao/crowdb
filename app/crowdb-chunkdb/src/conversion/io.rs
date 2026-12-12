// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Priority-lane adapter for background conversion and repair DiskIO.

use std::sync::Arc;

use arc_swap::ArcSwapOption;
use bytes::Bytes;
use crowdb_diskio_client::{
    DiskId, DiskioClient, DiskioClientConfig, Durability, SegmentTarget, DISKIO_DATA_CAPACITY,
};
use crowdb_paxos_kv_client::{HardwareClient, ServiceRegistryClient};
use crowdb_protocol::diskdb::rpc::Segment;

use crate::chunkdb_config::ConversionIoConfig;

#[derive(Debug, thiserror::Error)]
pub enum ConversionIoError {
    #[error("conversion DiskIO topology error: {0}")]
    Topology(String),
    #[error("conversion DiskIO operation failed: {0}")]
    Io(String),
}

/// Conversion-specific policy adapter over the shared semantic client.
pub struct ConversionDiskIo {
    client: ArcSwapOption<DiskioClient>,
    config: ConversionIoConfig,
}

impl ConversionDiskIo {
    pub fn deferred(config: ConversionIoConfig) -> Self {
        Self {
            client: ArcSwapOption::empty(),
            config,
        }
    }

    #[cfg(feature = "test-util")]
    #[must_use]
    pub fn empty_for_tests() -> Self {
        Self::deferred(ConversionIoConfig::default())
    }

    pub async fn connect(
        service: &ServiceRegistryClient,
        hardware: &HardwareClient,
    ) -> Result<Self, ConversionIoError> {
        Self::connect_with_config(service, hardware, &ConversionIoConfig::default()).await
    }

    pub async fn connect_with_config(
        service: &ServiceRegistryClient,
        hardware: &HardwareClient,
        config: &ConversionIoConfig,
    ) -> Result<Self, ConversionIoError> {
        let io = Self::deferred(config.clone());
        io.refresh(service, hardware).await?;
        Ok(io)
    }

    pub async fn refresh(
        &self,
        service: &ServiceRegistryClient,
        hardware: &HardwareClient,
    ) -> Result<(), ConversionIoError> {
        if let Some(client) = self.client.load_full() {
            return client
                .refresh()
                .await
                .map(|_| ())
                .map_err(|error| ConversionIoError::Topology(error.to_string()));
        }
        let client = DiskioClient::connect_with_clients(
            service.clone(),
            hardware.clone(),
            DiskioClientConfig {
                topology_refresh_interval_ms: self.config.route_refresh_interval_ms,
                normal_connections_per_endpoint: self.config.normal_connections_per_endpoint,
                priority_connections_per_endpoint: self.config.priority_connections_per_endpoint,
                rpc_workers: self.config.rpc_workers,
                ..DiskioClientConfig::default()
            },
        )
        .await
        .map_err(|error| ConversionIoError::Topology(error.to_string()))?;
        self.client.store(Some(Arc::new(client)));
        Ok(())
    }

    pub async fn read_segment(&self, segment: &Segment, unit_bytes: u64) -> Result<Bytes, ConversionIoError> {
        let length = u32::try_from(target(segment, unit_bytes)?.capacity())
            .map_err(|_| ConversionIoError::Io("segment read size exceeds u32".into()))?;
        self.read_segment_range(segment, unit_bytes, 0, length).await
    }

    /// Read a byte range from a segment without imposing frame alignment on
    /// callers. DiskIO owns any device-level read-modify policy.
    pub async fn read_segment_range(
        &self,
        segment: &Segment,
        unit_bytes: u64,
        offset: u64,
        length: u32,
    ) -> Result<Bytes, ConversionIoError> {
        let target = target(segment, unit_bytes)?;
        target.validate_range(offset, length as usize)?;
        let client = self.client()?;
        let options = client.normal_options().priority();
        let read = |position, count| client.read(target, position, count, options);
        if length <= DISKIO_DATA_CAPACITY {
            return read(offset, length).await.map_err(Into::into);
        }
        let mut data = Vec::with_capacity(length as usize);
        let mut position = 0;
        while position < length {
            let count = (length - position).min(DISKIO_DATA_CAPACITY);
            let block = read(offset + u64::from(position), count).await?;
            data.extend_from_slice(&block);
            position += count;
        }
        Ok(data.into())
    }

    pub async fn write_segment(
        &self,
        segment: &Segment,
        unit_bytes: u64,
        mut data: Bytes,
    ) -> Result<(), ConversionIoError> {
        let target = target(segment, unit_bytes)?;
        target.validate_range(0, data.len())?;
        let client = self.client()?;
        let options = client.normal_options().priority();
        let mut offset = 0;
        let window = DISKIO_DATA_CAPACITY as usize;
        while data.len() > window {
            client
                .write(
                    target,
                    offset,
                    data.split_to(window),
                    Durability::Buffered,
                    options,
                )
                .await?;
            offset += u64::from(DISKIO_DATA_CAPACITY);
        }
        client
            .write(target, offset, data, Durability::Buffered, options)
            .await
            .map_err(Into::into)
    }

    /// Prove completion and synchronization of earlier writes in this segment.
    /// Owner exclusion and late-request age must be established by the caller.
    pub async fn drain_segment(
        &self,
        segment: &Segment,
        unit_bytes: u64,
        deadline: std::time::Instant,
    ) -> Result<(), ConversionIoError> {
        let target = target(segment, unit_bytes)?;
        let client = self.client()?;
        let mut options = client.normal_options().priority();
        options.deadline = deadline;
        client
            .drain_segment(target, options)
            .await
            .map_err(|error| ConversionIoError::Io(error.to_string()))
    }

    pub async fn fsync_segment(&self, segment: &Segment) -> Result<(), ConversionIoError> {
        let disk_id = disk_id(segment)?;
        let client = self.client()?;
        client
            .fsync(disk_id, client.normal_options().priority())
            .await
            .map_err(|error| ConversionIoError::Io(error.to_string()))
    }

    fn client(&self) -> Result<Arc<DiskioClient>, ConversionIoError> {
        self.client
            .load_full()
            .ok_or_else(|| ConversionIoError::Topology("background DiskIO client is not connected".into()))
    }
}

impl From<crowdb_diskio_client::DiskioError> for ConversionIoError {
    fn from(error: crowdb_diskio_client::DiskioError) -> Self {
        Self::Io(error.to_string())
    }
}

fn target(segment: &Segment, unit_bytes: u64) -> Result<SegmentTarget, ConversionIoError> {
    let unit_size = u32::try_from(unit_bytes)
        .map_err(|_| ConversionIoError::Io("segment unit size exceeds u32".into()))?;
    SegmentTarget::new(
        disk_id(segment)?,
        segment.zone_index,
        segment.unit_offset,
        segment.unit_count,
        unit_size,
    )
    .map_err(|error| ConversionIoError::Io(error.to_string()))
}

fn disk_id(segment: &Segment) -> Result<DiskId, ConversionIoError> {
    segment
        .disk_id
        .map(|disk_id| DiskId::new(disk_id.high, disk_id.low))
        .ok_or_else(|| ConversionIoError::Topology("segment has no disk id".into()))
}
