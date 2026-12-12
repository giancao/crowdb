use crate::catalog::{CasOutcome, CatalogError};
use crate::error::ValidationError;
use crate::file::{MultipartPart, MultipartPhase, MultipartSession};
use crate::key::{CatalogScope, IcebergKey};
use crate::operation::mutation_identity;
use crate::record::StorageRecord;
use crowdb_access_multipart::next_part_revision;

use super::{check_live, MultipartRepository};

impl MultipartRepository {
    /// Publishes a streamed part with one CAS on that part number. The caller's
    /// admitted session snapshot bounds the part; later aborts leave an orphan
    /// for multipart cleanup instead of changing a different part's result.
    /// # Errors
    /// Rejects closed sessions, invalid parts, stale contexts and storage failures.
    pub async fn put_stream_part(
        &self,
        session: &MultipartSession,
        part: &MultipartPart,
        now_ms: u64,
    ) -> Result<Option<MultipartPart>, CatalogError> {
        self.put_stream_part_with_ownership(session, part, now_ms, None)
            .await
    }

    /// Transfers ownership immediately before the conditional part mutation.
    /// # Errors
    /// Returns invalid inputs, an expired session or an unconfirmed part mutation.
    pub async fn put_stream_part_with_ownership(
        &self,
        session: &MultipartSession,
        part: &MultipartPart,
        now_ms: u64,
        ownership: Option<&mut crowdb_chunk_client::UnpublishedLocations>,
    ) -> Result<Option<MultipartPart>, CatalogError> {
        session.validate()?;
        check_live(session, now_ms)?;
        if session.phase != MultipartPhase::Open {
            return Err(CatalogError::Conflict);
        }
        if u64::from(session.limits.max_parts)
            .checked_mul(session.limits.max_part_bytes)
            .map_or(true, |bytes| bytes > session.limits.max_staged_bytes)
        {
            return Err(ValidationError::Record.into());
        }
        part.validate_for(session)?;
        let before = self.read_part(&part.key()).await?;
        if let Some(before) = &before {
            before.validate_for(session)?;
        }
        let mut after = part.clone();
        after.revision = next_part_revision(before.as_ref().map(|before| before.revision))
            .ok_or(ValidationError::Record)?;
        after.modified_ms = now_ms;
        after.validate_for(session)?;
        let key = after.key().encode()?;
        let expected = before.as_ref().map(encode_part).transpose()?;
        let value = encode_part(&after)?;
        if let Some(guard) = ownership {
            guard.submitted();
        }
        let outcome = self
            .store
            .compare_exchange(
                &key,
                expected.as_deref(),
                &value,
                mutation_identity(&key, expected.as_deref(), &value),
            )
            .await?;
        let written = match outcome {
            CasOutcome::Applied(_) => Some(after),
            CasOutcome::Conflict(Some(existing)) if existing.bytes == value => Some(after),
            CasOutcome::Conflict(_) => None,
        };
        Ok(written)
    }

    /// Reads the current part for an `UploadPart` replacement. The later session
    /// compare-and-swap rejects a stale snapshot before the part becomes visible.
    /// # Errors
    /// Rejects invalid part numbers, phases and corrupt stored parts.
    pub async fn part_for_upload(
        &self,
        session: &MultipartSession,
        number: u16,
    ) -> Result<Option<MultipartPart>, CatalogError> {
        session.validate()?;
        if session.phase != MultipartPhase::Open {
            return Err(CatalogError::Busy);
        }
        if number == 0 || number > session.limits.max_parts {
            return Err(ValidationError::Record.into());
        }
        let mut suffix = session.upload.as_bytes().to_vec();
        suffix.extend_from_slice(&number.to_be_bytes());
        let key = IcebergKey::Catalog {
            catalog: session.context.catalog,
            scope: CatalogScope::MultipartPart,
            suffix,
        };
        let part = self.read_part(&key).await?;
        if let Some(part) = &part {
            part.validate_for(session)?;
        }
        Ok(part)
    }

    /// Reads a committed part only while the supplied session snapshot stays current.
    /// # Errors
    /// Rejects unresolved mutations, stale snapshots, invalid numbers and corrupt parts.
    pub async fn part(
        &self,
        session: &MultipartSession,
        number: u16,
    ) -> Result<Option<MultipartPart>, CatalogError> {
        session.validate()?;
        if number == 0 || number > session.limits.max_parts {
            return Err(ValidationError::Record.into());
        }
        if self.load(session.context, session.upload).await?.as_ref() != Some(session) {
            return Err(CatalogError::Busy);
        }
        let mut suffix = session.upload.as_bytes().to_vec();
        suffix.extend_from_slice(&number.to_be_bytes());
        let key = IcebergKey::Catalog {
            catalog: session.context.catalog,
            scope: CatalogScope::MultipartPart,
            suffix,
        };
        let part = self.read_part(&key).await?;
        if let Some(part) = &part {
            part.validate_for(session)?;
        }
        if self.load(session.context, session.upload).await?.as_ref() != Some(session) {
            return Err(CatalogError::Busy);
        }
        Ok(part)
    }

    async fn read_part(&self, key: &IcebergKey) -> Result<Option<MultipartPart>, CatalogError> {
        let Some(value) = self.store.get(&key.encode()?).await? else {
            return Ok(None);
        };
        let StorageRecord::MultipartPart(part) = StorageRecord::decode(key, &value.bytes)? else {
            return Err(ValidationError::Record.into());
        };
        Ok(Some(*part))
    }
}

fn encode_part(part: &MultipartPart) -> Result<Vec<u8>, ValidationError> {
    StorageRecord::MultipartPart(Box::new(part.clone())).encode()
}
