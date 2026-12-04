// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
use super::{ControlClient, CreateUpload, OpaqueId, UploadStatus};
use crate::{Error, UploadState};
use md5::{Digest, Md5};
use std::path::Path;
use tokio::io::AsyncWriteExt;
use tokio::io::{AsyncRead, AsyncReadExt};

const WINDOW: usize = 64 * 1024;

impl ControlClient {
    /// Uploads a caller-owned stream from its beginning. The caller supplies the
    /// exact length and optional digest, and reopens the source on retry.
    /// Existing parts are verified against replayed bytes; no source is modified.
    /// The source and HTTP transport each use bounded windows.
    /// # Errors
    /// Rejects changed/truncated sources, invalid bounds, ownership or transport failures.
    pub async fn upload_reader<R: AsyncRead + Unpin>(
        &self,
        reader: &mut R,
        request: &CreateUpload,
    ) -> Result<UploadStatus, Error> {
        validate(request)?;
        let status = self.create_upload(request).await?;
        if status.state == UploadState::Aborted {
            return Err(Error::Invalid("upload aborted".into()));
        }
        if status.id != request.id
            || status.length != request.length
            || status.part_size != request.part_size
            || (request.md5.is_some() && status.md5 != request.md5)
        {
            return Err(Error::Integrity);
        }
        let existing: std::collections::BTreeMap<_, _> =
            status.parts.iter().map(|part| (part.index, part)).collect();
        if existing.len() != status.parts.len() {
            return Err(Error::Integrity);
        }
        let mut remaining = request.length.0;
        let mut index = 0;
        let mut digest = Md5::new();
        let _credit = self.inner.reserve_transfer(2 * WINDOW)?;
        let mut buffer = vec![0; WINDOW];
        while remaining > 0 {
            let size = remaining.min(request.part_size);
            let accepted = existing.get(&index);
            let (mut sender, receiver) = tokio::io::duplex(WINDOW);
            let feed = async {
                let mut part_hash = Md5::new();
                let mut left = size;
                while left > 0 {
                    let n = usize::try_from(left.min(WINDOW as u64)).map_err(|_| Error::Limit)?;
                    reader.read_exact(&mut buffer[..n]).await?;
                    digest.update(&buffer[..n]);
                    part_hash.update(&buffer[..n]);
                    if accepted.is_none() {
                        sender.write_all(&buffer[..n]).await?;
                    }
                    left -= n as u64;
                }
                sender.shutdown().await?;
                Ok::<_, Error>(hex::encode(part_hash.finalize()))
            };
            let submit = async {
                if let Some(part) = accepted {
                    return Ok((*part).clone());
                }
                let response = self
                    .inner
                    .http
                    .put_reader(
                        &self.path(&["uploads", request.id.as_str(), "parts", &index.to_string()]),
                        receiver,
                        size,
                    )
                    .await
                    .map_err(|error| error.with_identity(request.id.as_str()))?;
                Ok::<_, Error>(serde_json::from_slice(&response)?)
            };
            let (md5, part) = tokio::try_join!(feed, submit)?;
            if part.index != index || part.length.0 != size || part.md5 != md5 {
                return Err(Error::Integrity);
            }
            remaining -= size;
            index += 1;
        }
        let mut extra = [0];
        if reader.read(&mut extra).await? != 0
            || request
                .md5
                .as_ref()
                .is_some_and(|expected| *expected != hex::encode(digest.finalize()))
        {
            return Err(Error::Integrity);
        }
        self.complete_upload(&request.id).await
    }

    /// Sends a local file in a single streaming request. Retain its ID to verify a retry.
    /// # Errors
    /// Returns file I/O, changed-source, capability, capacity or service errors.
    pub async fn upload_file(&self, path: impl AsRef<Path>, id: &OpaqueId) -> Result<UploadStatus, Error> {
        self.require("uploads").await?;
        let file = tokio::fs::File::open(path).await?;
        let bytes = self
            .inner
            .http
            .put_file(&self.path(&["uploads", id.as_str()]), file)
            .await
            .map_err(|e| e.with_identity(id.as_str()))?;
        Ok(serde_json::from_slice(&bytes)?)
    }
}
fn validate(request: &CreateUpload) -> Result<(), Error> {
    if request.length.0 == 0
        || request.part_size == 0
        || request.part_size > 5_u64 << 30
        || (request.length.0 > request.part_size && request.part_size < 5 << 20)
        || request.length.0.div_ceil(request.part_size) > 10000
    {
        return Err(Error::Limit);
    }
    if let Some(md5) = &request.md5 {
        if md5.len() != 32
            || !md5
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(Error::Invalid("upload digest".into()));
        }
    }
    Ok(())
}
