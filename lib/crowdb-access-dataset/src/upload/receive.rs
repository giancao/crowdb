// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! One Dataset write consumes one object or one MPU part.

use super::parts::{validate, CompletionRequest, PartInput};
use super::{decode_session, DatasetUploads, UploadError, UploadPart, UploadRecord, UploadState};
use bytes::{Bytes, BytesMut};
use crowdb_chunk_client::{ChunkIoWriter, PreparedLargeWrite};
use crowdb_protocol::chunkdb::rpc::Location;
use futures::{Stream, StreamExt};
use md5::{Digest, Md5};

impl DatasetUploads {
    /// Receives a complete object in one request and publishes the single accepted part.
    /// An estimated length only guides Dedicated prefetch. A declared length must match.
    /// # Errors
    /// Returns body, writer, expiry, checksum and publication errors.
    #[allow(clippy::too_many_arguments)]
    pub async fn put_direct_stream(
        &self,
        location: &[u8],
        length: Option<u64>,
        hint: Option<u64>,
        expected_md5: Option<[u8; 16]>,
        body: impl Stream<Item = Result<Bytes, UploadError>> + Send,
        now: u64,
        expires_at: u64,
    ) -> Result<UploadRecord, UploadError> {
        if let Some(stored) = self.store.get(location).await? {
            let mut existing = decode_session(&stored.bytes)?;
            if existing.state == UploadState::Aborted
                || (existing.state != UploadState::Claimed && now >= existing.expires_at)
            {
                return Err(UploadError::Conflict);
            }
            if matches!(existing.state, UploadState::Complete | UploadState::Claimed) {
                if existing.length != existing.part_size || length.is_some_and(|n| n != existing.length) {
                    return Err(UploadError::Conflict);
                }
                verify_replay(existing.length, existing.md5, expected_md5, body).await?;
                existing.parts = self.accepted_parts(location, &existing).await?;
                return Ok(existing);
            }
        }
        let input = self.receive(length, length, hint, expected_md5, body).await?;
        let size = input.length();
        let md5 = input.digest();
        self.create_session(location, size, size, Some(md5), expires_at)
            .await?;
        let part = self.put_input(location, 0, input, now).await?;
        let stored = self.store.get(location).await?.ok_or(UploadError::NotFound)?;
        let mut session = decode_session(&stored.bytes)?;
        match session.state {
            UploadState::Complete | UploadState::Claimed => {
                session.parts = vec![part];
                Ok(session)
            }
            UploadState::Open if now < session.expires_at => {
                self.publish_complete(
                    location,
                    &stored.bytes,
                    session,
                    vec![part],
                    CompletionRequest::Direct,
                )
                .await
            }
            _ => Err(UploadError::Conflict),
        }
    }

    /// Streams one independently retryable part and verifies its exact session geometry.
    /// # Errors
    /// Rejects a divergent retry, invalid length, checksum or unavailable storage.
    pub async fn put_part_stream(
        &self,
        location: &[u8],
        index: u32,
        declared: Option<u64>,
        expected_md5: Option<[u8; 16]>,
        body: impl Stream<Item = Result<Bytes, UploadError>> + Send,
        now: u64,
    ) -> Result<UploadPart, UploadError> {
        let length = self.validate_part_request(location, index, declared, now).await?;
        if let Some(stored) = self.store.get(&super::part_key(location, index)).await? {
            let entry = super::decode_part(&stored.bytes)?;
            if entry.state == super::PartState::Accepted {
                if entry.part.length != length {
                    return Err(UploadError::Integrity);
                }
                verify_replay(length, entry.part.md5, expected_md5, body).await?;
                return Ok(entry.part);
            }
        }
        let input = self
            .receive(declared, Some(length), None, expected_md5, body)
            .await?;
        self.put_input(location, index, input, now).await
    }

    pub(super) async fn validate_part_request(
        &self,
        location: &[u8],
        index: u32,
        declared: Option<u64>,
        now: u64,
    ) -> Result<u64, UploadError> {
        let session = self.session(location).await?;
        let start = u64::from(index)
            .checked_mul(session.part_size)
            .ok_or(UploadError::Invalid)?;
        let length = session
            .length
            .checked_sub(start)
            .ok_or(UploadError::Invalid)?
            .min(session.part_size);
        validate(&session, index, declared.unwrap_or(length), now)?;
        Ok(length)
    }

    async fn receive(
        &self,
        routing_length: Option<u64>,
        length: Option<u64>,
        hint: Option<u64>,
        expected_md5: Option<[u8; 16]>,
        body: impl Stream<Item = Result<Bytes, UploadError>> + Send,
    ) -> Result<PartInput, UploadError> {
        let mut writer = self.payloads.prepare_dedicated(routing_length, hint).await?;
        futures::pin_mut!(body);
        let result = async {
            let mut hash = Md5::new();
            let mut received = 0_u64;
            let mut small = BytesMut::new();
            loop {
                if let Some(active) = writer.as_mut() {
                    while !active.require_data() {
                        active.wait_for_capacity().await;
                    }
                }
                let Some(bytes) = body.next().await else { break };
                let bytes = bytes?;
                if bytes.is_empty() {
                    continue;
                }
                received = received
                    .checked_add(bytes.len() as u64)
                    .ok_or(UploadError::Invalid)?;
                if length.is_some_and(|limit| received > limit) {
                    return Err(UploadError::Invalid);
                }
                hash.update(&bytes);
                if let Some(w) = writer.as_mut() {
                    w.on_data(bytes).await?;
                } else {
                    small.extend_from_slice(&bytes);
                }
            }
            if received == 0 || length.is_some_and(|exact| exact != received) {
                return Err(UploadError::Invalid);
            }
            let md5: [u8; 16] = hash.finalize().into();
            if expected_md5.is_some_and(|expected| expected != md5) {
                return Err(UploadError::Invalid);
            }
            if let Some(w) = writer.as_mut() {
                let locations = w.on_finish().await?;
                if let Err(error) = validate_locations(received, &locations) {
                    let _ = self.payloads.discard_published(&locations).await;
                    return Err(error);
                }
                Ok(PartInput::Sealed(
                    received,
                    md5,
                    w.unpublished_locations(locations),
                ))
            } else {
                Ok(PartInput::Bytes(small.freeze(), md5))
            }
        }
        .await;
        if result.is_err() {
            if let Some(w) = writer.as_mut() {
                self.abort_writer(w).await;
            }
        }
        result
    }

    pub(super) async fn abort_writer(&self, writer: &mut PreparedLargeWrite) {
        if let Ok(locations) = writer.on_error().await {
            writer.unpublished_locations(locations).discard().await;
        }
    }
}

pub(super) fn validate_locations(length: u64, locations: &[Location]) -> Result<(), UploadError> {
    let mut offset = 0u64;
    for loc in locations {
        if loc.logical_offset != offset || loc.logical_length == 0 {
            return Err(UploadError::Integrity);
        }
        offset = offset
            .checked_add(loc.logical_length)
            .ok_or(UploadError::Integrity)?;
    }
    if offset != length {
        return Err(UploadError::Integrity);
    }
    Ok(())
}

async fn verify_replay(
    length: u64,
    md5: [u8; 16],
    expected: Option<[u8; 16]>,
    body: impl Stream<Item = Result<Bytes, UploadError>> + Send,
) -> Result<(), UploadError> {
    futures::pin_mut!(body);
    let mut hash = Md5::new();
    let mut remaining = length;
    while let Some(bytes) = body.next().await {
        let bytes = bytes?;
        remaining = remaining
            .checked_sub(bytes.len() as u64)
            .ok_or(UploadError::Conflict)?;
        hash.update(&bytes);
    }
    let actual: [u8; 16] = hash.finalize().into();
    if expected.is_some_and(|d| d != actual) {
        return Err(UploadError::Invalid);
    }
    if remaining != 0 || actual != md5 {
        return Err(UploadError::Conflict);
    }
    Ok(())
}
