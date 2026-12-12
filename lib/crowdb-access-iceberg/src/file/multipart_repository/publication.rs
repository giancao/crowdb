use crate::catalog::CatalogError;
use crate::error::ValidationError;
use crate::file::{
    FileContent, FileRecord, FileRepository, MultipartPhase, MultipartSelection, MultipartSession,
};
use crate::operation::PayloadStore;
use crate::record::StorageRecord;
use crowdb_access_multipart::MultipartComposer;
use sha2::{Digest, Sha256};

use super::{check_live, increment, MultipartMutation, MultipartRepository};

fn raw_md5(etag: &str) -> Result<[u8; 16], ValidationError> {
    let mut raw = [0_u8; 16];
    if etag.len() != 32 {
        return Err(ValidationError::Record);
    }
    for (byte, pair) in raw.iter_mut().zip(etag.as_bytes().chunks_exact(2)) {
        let pair = std::str::from_utf8(pair).map_err(|_| ValidationError::Record)?;
        *byte = u8::from_str_radix(pair, 16).map_err(|_| ValidationError::Record)?;
    }
    Ok(raw)
}

impl MultipartRepository {
    /// Publishes selected durable part locations without reading or rewriting part bytes.
    /// # Errors
    /// Rejects changed parts, mixed storage formats, oversized descriptors and stale sessions.
    pub async fn prepare_stream_publication(
        &self,
        session: &MultipartSession,
        selection: &MultipartSelection,
        now_ms: u64,
    ) -> Result<MultipartMutation<()>, CatalogError> {
        session.validate()?;
        check_live(session, now_ms)?;
        if session.phase != MultipartPhase::Completing {
            return Err(CatalogError::Conflict);
        }
        let completion = session.completion.as_ref().ok_or(ValidationError::Record)?;
        if selection.count() != completion.selected_parts
            || <[u8; 32]>::from(Sha256::digest(selection.encode())) != completion.selection.digest
        {
            return Err(ValidationError::Record.into());
        }
        let current = self.load(session.context, session.upload).await?;
        if current.as_ref() != Some(session) {
            return Ok(MultipartMutation::Conflict(current));
        }
        let mut composer = MultipartComposer::new(session.limits.max_file_bytes);
        for stream in selection.snapshots() {
            let raw_md5 = raw_md5(&stream.etag)?;
            let locations = stream.locations()?;
            composer
                .push(stream.length, raw_md5, &locations)
                .map_err(|_| ValidationError::Record)?;
        }
        let assembled = composer.finish().map_err(|_| ValidationError::Record)?;
        let record = FileRecord::from_uploaded_locations(
            session.owner.file,
            session.location.clone(),
            &assembled.locations,
            assembled.length,
            assembled.etag,
        )?;
        let value = StorageRecord::File(Box::new(record)).encode()?;
        let publication = PayloadStore::new(self.store.clone())
            .put(session.context.catalog, session.upload, &value)
            .await?;
        let mut next = increment(session)?;
        next.phase = MultipartPhase::Publishing;
        let completion = next.completion.as_mut().ok_or(ValidationError::Record)?;
        completion.progress.next_part = selection.count();
        completion.progress.completed_bytes = assembled.length;
        completion.publication = Some(publication);
        self.exchange_state(session, &next, ()).await
    }

    /// Publishes a frozen seal or replays the exact previously selected file identity.
    /// # Errors
    /// Rejects changed intent, immutable-location conflicts and uncertain writes.
    pub async fn publish(
        &self,
        session: &MultipartSession,
    ) -> Result<MultipartMutation<FileRecord>, CatalogError> {
        session.validate()?;
        if !matches!(
            session.phase,
            MultipartPhase::Publishing | MultipartPhase::Published
        ) {
            return Err(CatalogError::Conflict);
        }
        let current = self.load(session.context, session.upload).await?;
        if current.as_ref() != Some(session) {
            return Ok(MultipartMutation::Conflict(current));
        }
        let candidate = self.publication_intent(session).await?;
        let files = FileRepository::new(self.store.clone());
        if session.phase == MultipartPhase::Published {
            let selected = files
                .load(session.context, &session.location)
                .await?
                .ok_or(ValidationError::Record)?;
            if Some(selected.file) != session.published
                || selected.length != candidate.length
                || selected.digest != candidate.digest
                || selected.kind != candidate.kind
                || selected.format != candidate.format
                || selected.content != candidate.content
            {
                return Err(ValidationError::Record.into());
            }
            return Ok(MultipartMutation::Applied {
                session: session.clone(),
                value: selected,
            });
        }
        let mut next = increment(session)?;
        let selected = match files.publish(session.context, &candidate).await {
            Ok(selected) => selected,
            Err(CatalogError::Conflict) => {
                self.retain_location_conflict(session, &candidate, &files).await?;
                return Err(CatalogError::Conflict);
            }
            Err(error) => return Err(error),
        };
        next.phase = MultipartPhase::Published;
        next.published = Some(selected.file);
        self.exchange_state(session, &next, selected).await
    }

    async fn retain_location_conflict(
        &self,
        session: &MultipartSession,
        candidate: &FileRecord,
        files: &FileRepository,
    ) -> Result<(), CatalogError> {
        if let Some(selected) = files.load(session.context, &session.location).await? {
            if selected.length != candidate.length
                || selected.digest != candidate.digest
                || selected.kind != candidate.kind
                || selected.format != candidate.format
                || selected.content != candidate.content
            {
                let mut next = increment(session)?;
                next.phase = MultipartPhase::Conflicted;
                self.exchange(session, &next).await?;
            }
        }
        Ok(())
    }

    async fn publication_intent(&self, session: &MultipartSession) -> Result<FileRecord, CatalogError> {
        let completion = session.completion.as_ref().ok_or(ValidationError::Record)?;
        let reference = completion.publication.as_ref().ok_or(ValidationError::Record)?;
        let bytes = PayloadStore::new(self.store.clone()).get(reference).await?;
        let key = crate::file::canonical_file_key(&session.location);
        let StorageRecord::File(record) = StorageRecord::decode(&key, &bytes)? else {
            return Err(ValidationError::Record.into());
        };
        if record.file != session.owner.file
            || record.location != session.location
            || record.length != completion.progress.completed_bytes
            || !matches!(record.content, FileContent::Locations { .. })
        {
            return Err(ValidationError::Record.into());
        }
        Ok(*record)
    }
}
