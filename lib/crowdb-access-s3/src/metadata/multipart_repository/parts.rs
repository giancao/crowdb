// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Per-part conditional publication after one upload admission.

use crowdb_access_multipart::{live_at, next_part_revision};

use super::{
    MetadataKey, MultipartPartRecord, MultipartPhase, MultipartRepository, MultipartRepositoryError,
    MultipartSessionRecord, PutIfAbsentOutcome,
};

enum PartExchange {
    Applied,
    Conflict(Option<MultipartPartRecord>),
}

impl MultipartRepository {
    /// Publish an immutable generation and conditionally replace the part pointer.
    ///
    /// # Errors
    /// Rejects invalid parts, closed or expired uploads and unconfirmed storage writes.
    pub async fn put_stream_part(
        &self,
        session: &MultipartSessionRecord,
        part: &MultipartPartRecord,
        now_ms: u64,
    ) -> Result<MultipartPartRecord, MultipartRepositoryError> {
        self.put_stream_part_tracked(session, part, now_ms, &mut None)
            .await
    }

    pub(crate) async fn put_stream_part_tracked(
        &self,
        session: &MultipartSessionRecord,
        part: &MultipartPartRecord,
        now_ms: u64,
        retained: &mut Option<u64>,
    ) -> Result<MultipartPartRecord, MultipartRepositoryError> {
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            self.publish_part(session, part, now_ms, retained),
        )
        .await
        .map_err(|_| MultipartRepositoryError::Busy)?
    }

    async fn persist_generation(
        &self,
        session: &MultipartSessionRecord,
        mut after: MultipartPartRecord,
        retained_revision: &mut Option<u64>,
    ) -> Result<MultipartPartRecord, MultipartRepositoryError> {
        loop {
            let key = MetadataKey::multipart_part_generation(
                &self.tenant,
                session.bucket_id,
                &session.upload_id,
                after.number,
                after.revision,
            )?;
            let value = after.encode()?;
            let previous = *retained_revision;
            retained_revision.get_or_insert(after.revision);
            match self.store.put_if_absent(key, value).await? {
                PutIfAbsentOutcome::Inserted { .. } => return Ok(after),
                PutIfAbsentOutcome::Existing(existing) => {
                    let retained = MultipartPartRecord::decode(
                        &existing.value,
                        after.bucket_id,
                        &after.upload_id,
                        after.number,
                    )?;
                    if retained.locations != after.locations {
                        *retained_revision = previous;
                    }
                    if retained.revision != after.revision {
                        return Err(MultipartRepositoryError::InvalidPart);
                    }
                    if retained.length == after.length && retained.raw_md5 == after.raw_md5 {
                        return Ok(retained);
                    }
                    // A competing writer may leave a different immutable candidate.
                    // Preserve it and select a fresh monotonically increasing revision.
                    after.revision =
                        next_part_revision(Some(after.revision)).ok_or(MultipartRepositoryError::Conflict)?;
                }
            }
        }
    }

    async fn publish_part(
        &self,
        session: &MultipartSessionRecord,
        part: &MultipartPartRecord,
        now_ms: u64,
        retained: &mut Option<u64>,
    ) -> Result<MultipartPartRecord, MultipartRepositoryError> {
        let observed = self
            .load(session)
            .await?
            .ok_or(MultipartRepositoryError::Conflict)?;
        let session = &observed;
        validate_part(session, part)?;
        if session.phase != MultipartPhase::Open || !live_at(session.created_ms, session.expires_ms, now_ms) {
            return Err(MultipartRepositoryError::Conflict);
        }
        let mut before = self.part(session, part.number).await?;
        if let Some(existing) = &before {
            if existing.length == part.length && existing.raw_md5 == part.raw_md5 {
                return Ok(existing.clone());
            }
        }
        loop {
            if let Some(existing) = &before {
                if existing.length == part.length && existing.raw_md5 == part.raw_md5 {
                    self.acknowledge_independent_part(session, existing, now_ms)
                        .await?;
                    return Ok(existing.clone());
                }
            }
            let mut after = part.clone();
            after.revision = next_part_revision(before.as_ref().map(|part| part.revision))
                .ok_or(MultipartRepositoryError::Conflict)?;
            after.modified_ms = now_ms;
            let after = self.persist_generation(session, after, retained).await?;
            match self
                .exchange_independent_part(session, before.as_ref(), &after)
                .await?
            {
                PartExchange::Applied => {
                    self.acknowledge_independent_part(session, &after, now_ms).await?;
                    return Ok(after);
                }
                PartExchange::Conflict(observed) => before = observed,
            }
        }
    }

    async fn exchange_independent_part(
        &self,
        session: &MultipartSessionRecord,
        before: Option<&MultipartPartRecord>,
        after: &MultipartPartRecord,
    ) -> Result<PartExchange, MultipartRepositoryError> {
        let key =
            MetadataKey::multipart_part(&self.tenant, session.bucket_id, &session.upload_id, after.number)?;
        let value = after.encode()?;
        let (applied, observed) = if let Some(before) = before {
            self.store
                .compare_exchange_observed(key, before.encode()?, value)
                .await?
        } else {
            match self.store.put_if_absent(key, value).await? {
                PutIfAbsentOutcome::Inserted { .. } => (true, None),
                PutIfAbsentOutcome::Existing(observed) => (false, Some(observed)),
            }
        };
        if applied {
            return Ok(PartExchange::Applied);
        }
        Ok(PartExchange::Conflict(
            observed
                .map(|observed| {
                    MultipartPartRecord::decode(
                        &observed.value,
                        session.bucket_id,
                        &session.upload_id,
                        after.number,
                    )
                })
                .transpose()?,
        ))
    }

    async fn acknowledge_independent_part(
        &self,
        session: &MultipartSessionRecord,
        part: &MultipartPartRecord,
        now_ms: u64,
    ) -> Result<(), MultipartRepositoryError> {
        let current = self
            .load(session)
            .await?
            .ok_or(MultipartRepositoryError::Conflict)?;
        validate_part(&current, part)?;
        match current.phase {
            MultipartPhase::Open if live_at(current.created_ms, current.expires_ms, now_ms) => Ok(()),
            MultipartPhase::Publishing => Ok(()),
            _ => Err(MultipartRepositoryError::Conflict),
        }
    }
}

fn validate_part(
    session: &MultipartSessionRecord,
    part: &MultipartPartRecord,
) -> Result<(), MultipartRepositoryError> {
    if part.bucket_id != session.bucket_id
        || part.upload_id != session.upload_id
        || part.number == 0
        || part.number > session.max_parts
        || part.length > session.max_part_bytes
    {
        return Err(MultipartRepositoryError::Conflict);
    }
    Ok(())
}
