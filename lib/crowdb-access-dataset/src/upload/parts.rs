// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{
    decode_part, decode_session, encode, encode_session, part_count, part_key, DatasetUploads, PartEntry,
    PartState, UploadError, UploadPart, UploadRecord, UploadState, WRITE_LEASE_SECONDS,
};
use crate::{CasOutcome, OperationId};
use async_trait::async_trait;
use bytes::Bytes;
use crowdb_chunk_client::{ChunkIoWriter, FramedWriteBuffer, IoError, SmallWriteIntent};
use crowdb_protocol::chunkdb::rpc::Location;
use std::sync::Arc;

pub(super) enum CompletionRequest {
    Multipart,
    Direct,
}

impl DatasetUploads {
    /// # Errors
    /// Rejects divergent bytes, expiry, invalid sizes and storage failures.
    pub async fn put_part(
        &self,
        location: &[u8],
        index: u32,
        data: Bytes,
        now: u64,
    ) -> Result<UploadPart, UploadError> {
        let md5 = super::digest(&data);
        self.put_input(location, index, PartInput::Bytes(data, md5), now)
            .await
    }

    /// Writes final storage frames with a caller-computed logical digest.
    /// Completion verifies stored bytes against this digest before publication.
    /// # Errors
    /// Rejects divergent identity/length, unsupported storage or failed durability.
    pub async fn put_framed_part(
        &self,
        location: &[u8],
        index: u32,
        data: Box<dyn FramedWriteBuffer>,
        md5: [u8; 16],
        now: u64,
    ) -> Result<UploadPart, UploadError> {
        self.put_input(location, index, PartInput::Framed(data, md5), now)
            .await
    }

    pub(super) async fn put_input(
        &self,
        location: &[u8],
        index: u32,
        data: PartInput,
        now: u64,
    ) -> Result<UploadPart, UploadError> {
        let session = self.session(location).await?;
        let length = data.length();
        validate(&session, index, length, now)?;
        let key = part_key(location, index);
        let pending = PartEntry {
            version: 1,
            owner: OperationId::random(),
            deadline: now.saturating_add(WRITE_LEASE_SECONDS),
            state: PartState::Reserved,
            part: UploadPart {
                index,
                length,
                md5: data.digest(),
                locations: Vec::new(),
            },
        };
        let expected = match self.store.get(&key).await? {
            None => None,
            Some(value) => {
                let existing = decode_part(&value.bytes)?;
                if existing.part.md5 != pending.part.md5 || existing.part.length != pending.part.length {
                    return Err(UploadError::Conflict);
                }
                match existing.state {
                    PartState::Accepted => {
                        return Ok(existing.part);
                    }
                    PartState::Intent => match self.payloads.durability(&existing.part.locations).await? {
                        crate::PayloadDurability::Durable => {
                            return self.accept_existing(location, &key, &existing, false).await
                        }
                        crate::PayloadDurability::Verify if now >= existing.deadline => {
                            return self.accept_existing(location, &key, &existing, true).await
                        }
                        crate::PayloadDurability::Verify | crate::PayloadDurability::Pending => {
                            return Err(UploadError::Pending)
                        }
                        crate::PayloadDurability::Abandoned => {
                            if !self.payloads.discard(&existing.part.locations).await? {
                                return Err(UploadError::Pending);
                            }
                            Some(value.bytes)
                        }
                    },
                    PartState::Reserved if now >= existing.deadline => Some(value.bytes),
                    PartState::Reserved => return Err(UploadError::Pending),
                    PartState::Reclaimed => return Err(UploadError::Conflict),
                }
            }
        };
        if session.state != UploadState::Open {
            return Err(UploadError::Conflict);
        }
        if !matches!(
            self.store
                .compare_exchange(&key, expected.as_deref(), &encode(&pending)?)
                .await?,
            CasOutcome::Applied(_)
        ) {
            return Err(UploadError::Pending);
        }
        self.write_reserved(location, key, pending, data).await
    }

    async fn write_reserved(
        &self,
        location: &[u8],
        key: Vec<u8>,
        pending: PartEntry,
        data: PartInput,
    ) -> Result<UploadPart, UploadError> {
        let length = data.length();
        if let PartInput::Sealed(_, _, locations) = data {
            return self.accept_dedicated(location, &key, &pending, locations).await;
        }
        if let Some(mut writer) = self.payloads.prepare_dedicated(Some(length), None).await? {
            let result = async {
                match data {
                    PartInput::Bytes(bytes, _) => writer.on_data(bytes).await?,
                    PartInput::Framed(owner, _) => writer.on_framed_data(owner).await?,
                    PartInput::Sealed(..) => unreachable!(),
                };
                writer.on_finish().await
            }
            .await;
            let locations = match result {
                Ok(locations) => locations,
                Err(error) => {
                    self.abort_writer(&mut writer).await;
                    return Err(error.into());
                }
            };
            let candidate = writer.unpublished_locations(locations);
            super::receive::validate_locations(length, candidate.locations())?;
            return self.accept_dedicated(location, &key, &pending, candidate).await;
        }
        let intent = Arc::new(PartIntent {
            uploads: self.clone(),
            session: location.to_vec(),
            key: key.clone(),
            pending: pending.clone(),
        });
        let locations = match data {
            PartInput::Sealed(..) => unreachable!(),
            PartInput::Bytes(bytes, _) => self.payloads.write(&key, bytes, intent).await?,
            PartInput::Framed(buffer, _) => self.payloads.write_framed(&key, buffer, intent).await?,
        };
        let mut entry = pending;
        entry.state = PartState::Intent;
        entry.part.locations = locations;
        self.accept_part(location, &key, &entry).await
    }

    async fn accept_existing(
        &self,
        location: &[u8],
        key: &[u8],
        entry: &PartEntry,
        synchronize: bool,
    ) -> Result<UploadPart, UploadError> {
        if self.session(location).await?.state != UploadState::Open {
            return Err(UploadError::Conflict);
        }
        let bytes = if synchronize {
            self.payloads.read_intent(&entry.part.locations).await
        } else {
            self.payloads.read(&entry.part.locations).await
        };
        let bytes = bytes.map_err(|error| match error {
            UploadError::Storage(_) => UploadError::Pending,
            other => other,
        })?;
        super::validate_part_bytes(&entry.part, &bytes)?;
        self.accept_part(location, key, entry).await
    }

    async fn accept_dedicated(
        &self,
        location: &[u8],
        key: &[u8],
        entry: &PartEntry,
        mut candidate: crowdb_chunk_client::UnpublishedLocations,
    ) -> Result<UploadPart, UploadError> {
        let locations = candidate.locations().to_vec();
        self.accept_locations(location, key, entry, locations, Some(&mut candidate))
            .await
    }

    async fn accept_part(
        &self,
        location: &[u8],
        key: &[u8],
        entry: &PartEntry,
    ) -> Result<UploadPart, UploadError> {
        self.accept_locations(location, key, entry, entry.part.locations.clone(), None)
            .await
    }

    async fn accept_locations(
        &self,
        location: &[u8],
        key: &[u8],
        entry: &PartEntry,
        locations: Vec<Location>,
        mut candidate: Option<&mut crowdb_chunk_client::UnpublishedLocations>,
    ) -> Result<UploadPart, UploadError> {
        if self.session(location).await?.state != UploadState::Open {
            return Err(UploadError::Conflict);
        }
        let mut accepted = entry.clone();
        accepted.part.locations = locations;
        accepted.state = PartState::Accepted;
        let value = encode(&accepted)?;
        if key.len().saturating_add(value.len()) > 1024 * 1024 {
            return Err(UploadError::Capacity);
        }
        let before = encode(entry)?;
        if let Some(guard) = candidate.as_mut() {
            guard.submitted();
        }
        match self.store.compare_exchange(key, Some(&before), &value).await {
            Ok(CasOutcome::Applied(_)) => {}
            Ok(CasOutcome::Conflict(Some(value))) if decode_part(&value.bytes)? == accepted => {}
            Ok(CasOutcome::Conflict(_)) => {
                if let Some(guard) = candidate {
                    guard.rejected();
                    guard.discard().await;
                }
                return Err(UploadError::Conflict);
            }
            Err(error) => {
                if candidate.is_some() {
                    match self.store.get(key).await {
                        Ok(Some(value)) if value.bytes == encode(&accepted)? => return Ok(accepted.part),
                        Ok(Some(value)) => {
                            let winner = decode_part(&value.bytes)?;
                            if winner.owner != entry.owner && winner.part.locations != accepted.part.locations
                            {
                                if let Some(guard) = candidate {
                                    guard.rejected();
                                    guard.discard().await;
                                }
                            }
                        }
                        _ => {}
                    }
                }
                return Err(error.into());
            }
        }
        Ok(accepted.part)
    }

    /// # Errors
    /// Rejects missing, expired or corrupt parts; repeats are idempotent.
    pub async fn complete(&self, location: &[u8], now: u64) -> Result<UploadRecord, UploadError> {
        let stored = self.store.get(location).await?.ok_or(UploadError::NotFound)?;
        let mut session = decode_session(&stored.bytes)?;
        if matches!(session.state, UploadState::Complete | UploadState::Claimed) {
            session.parts = self.accepted_parts(location, &session).await?;
            return Ok(session);
        }
        if session.state != UploadState::Open || now >= session.expires_at {
            return Err(UploadError::Conflict);
        }
        let parts = self.accepted_parts(location, &session).await?;
        if parts.len() != part_count(&session) as usize {
            return Err(UploadError::Conflict);
        }
        session.md5 = self.verify_completion(&session, &parts).await?;
        self.publish_complete(
            location,
            &stored.bytes,
            session,
            parts,
            CompletionRequest::Multipart,
        )
        .await
    }

    pub(super) async fn publish_complete(
        &self,
        location: &[u8],
        expected: &[u8],
        mut session: UploadRecord,
        parts: Vec<UploadPart>,
        request: CompletionRequest,
    ) -> Result<UploadRecord, UploadError> {
        session.state = UploadState::Complete;
        let complete = encode_session(&session)?;
        let outcome = match self
            .store
            .compare_exchange(location, Some(expected), &complete)
            .await
        {
            Ok(outcome) => outcome,
            // A multipart client can retry completion without resending the body.
            Err(error) if matches!(request, CompletionRequest::Multipart) => return Err(error.into()),
            Err(error) => {
                if let Ok(Some(observed)) = self.store.get(location).await {
                    if observed.bytes == complete {
                        session.parts = parts;
                        return Ok(session);
                    }
                }
                return Err(error.into());
            }
        };
        match outcome {
            CasOutcome::Applied(_) => {
                session.parts = parts;
                Ok(session)
            }
            CasOutcome::Conflict(Some(value)) => {
                let mut observed = decode_session(&value.bytes)?;
                if !matches!(observed.state, UploadState::Complete | UploadState::Claimed) {
                    return Err(UploadError::Conflict);
                }
                observed.parts = parts;
                Ok(observed)
            }
            CasOutcome::Conflict(None) => Err(UploadError::Conflict),
        }
    }
}

struct PartIntent {
    uploads: DatasetUploads,
    session: Vec<u8>,
    key: Vec<u8>,
    pending: PartEntry,
}
#[async_trait]
impl SmallWriteIntent for PartIntent {
    async fn before_write(&self, location: &Location) -> crowdb_chunk_client::Result<()> {
        self.persist(location)
            .await
            .map_err(|_| IoError::MetadataConflict("Dataset part intent rejected".into()))
    }
}
impl PartIntent {
    async fn persist(&self, location: &Location) -> Result<(), UploadError> {
        if location.logical_offset != 0 || location.logical_length != self.pending.part.length {
            return Err(UploadError::Conflict);
        }
        let mut intent = self.pending.clone();
        intent.state = PartState::Intent;
        intent.part.locations = vec![location.clone()];
        match self
            .uploads
            .store
            .compare_exchange(&self.key, Some(&encode(&self.pending)?), &encode(&intent)?)
            .await?
        {
            CasOutcome::Applied(_) => {}
            CasOutcome::Conflict(Some(value)) if decode_part(&value.bytes)? == intent => {}
            CasOutcome::Conflict(_) => return Err(UploadError::Conflict),
        }
        if self.uploads.session(&self.session).await?.state != UploadState::Open {
            return Err(UploadError::Conflict);
        }
        Ok(())
    }
}
pub(super) enum PartInput {
    Sealed(u64, [u8; 16], crowdb_chunk_client::UnpublishedLocations),
    Bytes(Bytes, [u8; 16]),
    Framed(Box<dyn FramedWriteBuffer>, [u8; 16]),
}
impl PartInput {
    pub(super) fn length(&self) -> u64 {
        match self {
            Self::Bytes(bytes, _) => bytes.len() as u64,
            Self::Sealed(length, _, _) => *length,
            Self::Framed(buffer, _) => buffer.logical_len(),
        }
    }
    pub(super) fn digest(&self) -> [u8; 16] {
        match self {
            Self::Bytes(_, digest) | Self::Sealed(_, digest, _) | Self::Framed(_, digest) => *digest,
        }
    }
}

pub(super) fn validate(session: &UploadRecord, index: u32, length: u64, now: u64) -> Result<(), UploadError> {
    if session.state == UploadState::Aborted
        || (session.state != UploadState::Claimed && now >= session.expires_at)
    {
        return Err(UploadError::Conflict);
    }
    let offset = u64::from(index)
        .checked_mul(session.part_size)
        .ok_or(UploadError::Invalid)?;
    if offset >= session.length || length != (session.length - offset).min(session.part_size) {
        return Err(UploadError::Invalid);
    }
    Ok(())
}
