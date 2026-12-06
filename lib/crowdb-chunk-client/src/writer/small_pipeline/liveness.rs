// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{advance_chunk_with_grant, Arc, ChunkState, Duration, IoError, OwnedChunk, Result};
use tokio::time::{timeout_at, Instant};

#[derive(Clone, Copy)]
pub(super) struct WriterLease {
    pub(super) renew_at: Instant,
    pub(super) deadline: Instant,
}

impl WriterLease {
    pub(super) fn from_reply(sent: Instant, remaining_ms: u64) -> Result<Self> {
        let remaining = Duration::from_millis(remaining_ms);
        let deadline = sent.checked_add(remaining).ok_or(IoError::WriterLeaseExpired)?;
        if Instant::now() >= deadline {
            return Err(IoError::WriterLeaseExpired);
        }
        Ok(Self {
            renew_at: sent + remaining / 2,
            deadline,
        })
    }

    pub(super) fn expired(self) -> bool {
        Instant::now() >= self.deadline
    }
}

impl OwnedChunk {
    pub(super) async fn maintain_lease(&mut self) -> Result<()> {
        if self.lease_lost || self.lease.expired() {
            self.lease_lost = true;
            return Err(IoError::WriterLeaseExpired);
        }
        if Instant::now() < self.lease.renew_at {
            return Ok(());
        }
        let deadline = self.lease.deadline;
        let result = timeout_at(deadline, self.renew_chunk_lease()).await;
        match result {
            Ok(Ok(lease)) if Instant::now() < deadline && !lease.expired() => {
                self.lease = lease;
                return Ok(());
            }
            Ok(Err(error)) => tracing::warn!(chunk_id = ?self.chunk.id, %error, "writer renewal failed"),
            _ => tracing::warn!(chunk_id = ?self.chunk.id, "writer renewal missed its deadline"),
        }
        self.lease_lost = true;
        Err(IoError::WriterLeaseExpired)
    }

    async fn renew_chunk_lease(&mut self) -> Result<WriterLease> {
        self.flush_pending_conversion().await?;
        let chunk_id = self
            .chunk
            .id
            .ok_or_else(|| IoError::AllocationFailed("shared chunk missing id".into()))?;
        let request_ms = u64::try_from(self.policy.writer_lease.as_millis()).unwrap_or(u64::MAX);
        let mut backoff = Duration::from_millis(50);
        let sent = Instant::now();
        let (refreshed, lease) = loop {
            if Instant::now() >= self.lease.deadline {
                return Err(IoError::WriterLeaseExpired);
            }
            match advance_chunk_with_grant(
                Arc::clone(&self.allocator),
                chunk_id,
                self.writer_epoch,
                self.chunk.modify_ts,
                self.chunk.acknowledged_cursor,
                request_ms,
            )
            .await
            {
                Ok((chunk, grant_ms)) => {
                    break (chunk, WriterLease::from_reply(sent, grant_ms.min(request_ms))?)
                }
                Err(IoError::TransientMetadata(_)) => {
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(1));
                }
                Err(error) => return Err(error),
            }
        };
        if refreshed.id != Some(chunk_id)
            || refreshed.writer_epoch != self.writer_epoch
            || refreshed.state != ChunkState::Active as i32
        {
            return Err(IoError::MetadataConflict(
                "shared chunk ownership changed during lease renewal".into(),
            ));
        }
        self.chunk = refreshed;
        Ok(lease)
    }
}
