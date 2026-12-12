use crate::catalog::CatalogContext;
use crate::error::ValidationError;
use crate::key::{CatalogScope, FileId, IcebergKey, OperationId};
use crate::operation::PayloadReference;
use crowdb_access_multipart::MultipartBounds;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{FileIdentity, FileLocation};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MultipartLimits {
    pub max_parts: u16,
    pub max_part_bytes: u64,
    pub max_file_bytes: u64,
    pub max_staged_bytes: u64,
    pub ttl_ms: u64,
}

impl MultipartLimits {
    /// # Errors
    /// Rejects missing or incoherent independent multipart limits.
    pub fn validate(self) -> Result<(), ValidationError> {
        if !(MultipartBounds {
            max_parts: self.max_parts,
            max_part_bytes: self.max_part_bytes,
            max_object_bytes: self.max_file_bytes,
            max_staged_bytes: self.max_staged_bytes,
        })
        .valid()
            || self.max_staged_bytes > u64::MAX / 8
            || self.ttl_ms == 0
            || self.ttl_ms > 7 * 24 * 60 * 60 * 1000
        {
            return Err(ValidationError::Record);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AssemblyProgress {
    pub selection: [u8; 32],
    pub next_part: u16,
    pub completed_bytes: u64,
}

pub use crowdb_access_multipart::MultipartPhase;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MultipartCompletion {
    pub selection: PayloadReference,
    pub selected_parts: u16,
    pub progress: AssemblyProgress,
    pub publication: Option<PayloadReference>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MultipartSession {
    pub context: CatalogContext,
    pub upload: OperationId,
    pub owner: FileIdentity,
    pub location: FileLocation,
    pub principal: [u8; 32],
    pub revision: u64,
    pub created_ms: u64,
    pub expires_ms: u64,
    pub limits: MultipartLimits,
    pub phase: MultipartPhase,
    pub completion: Option<MultipartCompletion>,
    pub published: Option<FileId>,
}

impl MultipartSession {
    #[must_use]
    pub fn key(&self) -> IcebergKey {
        IcebergKey::Catalog {
            catalog: self.context.catalog,
            scope: CatalogScope::MultipartSession,
            suffix: self.upload.as_bytes().to_vec(),
        }
    }

    /// # Errors
    /// Rejects mismatched identities, invalid bounds and incoherent durable phases.
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.context.validate()?;
        self.limits.validate()?;
        if self.owner.table != self.location.table()
            || self.owner.table.catalog != self.context.catalog
            || self.revision == 0
            || self.expires_ms.checked_sub(self.created_ms) != Some(self.limits.ttl_ms)
        {
            return Err(ValidationError::Record);
        }
        if let Some(completion) = &self.completion {
            completion.validate(self)?;
        }
        let completion = self.completion.as_ref();
        let valid = match self.phase {
            MultipartPhase::Open => self.completion.is_none() && self.published.is_none(),
            MultipartPhase::Completing => {
                completion.is_some_and(|completion| completion.publication.is_none())
                    && self.published.is_none()
            }
            MultipartPhase::Publishing | MultipartPhase::Conflicted => {
                completion.is_some_and(|completion| completion.publication.is_some())
                    && self.published.is_none()
            }
            MultipartPhase::Published => {
                completion.is_some_and(|completion| completion.publication.is_some())
                    && self.published.is_some()
            }
            MultipartPhase::Aborted => self.published.is_none(),
        };
        if !valid {
            return Err(ValidationError::Record);
        }
        Ok(())
    }
}

impl MultipartCompletion {
    fn validate(&self, session: &MultipartSession) -> Result<(), ValidationError> {
        self.selection.validate()?;
        let progress = &self.progress;
        if self.selection.catalog != session.context.catalog
            || self.selection.operation != session.upload
            || self.selection.length == 0
            || self.selection.digest != progress.selection
            || self.selected_parts == 0
            || self.selected_parts > session.limits.max_parts
            || progress.next_part > self.selected_parts
            || progress.completed_bytes > session.limits.max_file_bytes
            || (self.publication.is_none() && (progress.next_part != 0 || progress.completed_bytes != 0))
        {
            return Err(ValidationError::Record);
        }
        if self.publication.is_some() && progress.next_part != self.selected_parts {
            return Err(ValidationError::Record);
        }
        if let Some(publication) = &self.publication {
            publication.validate()?;
            if publication.catalog != session.context.catalog
                || publication.operation != session.upload
                || publication.length == 0
                || publication.length > crate::record::MAX_RECORD_BYTES
            {
                return Err(ValidationError::Record);
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MultipartPart {
    pub upload: OperationId,
    pub number: u16,
    pub revision: u64,
    pub modified_ms: u64,
    pub owner: FileIdentity,
    pub stream: MultipartStreamPart,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct MultipartStreamPart {
    pub length: u64,
    pub bytes: Vec<u8>,
    pub etag: String,
}

impl MultipartPart {
    #[must_use]
    pub fn key(&self) -> IcebergKey {
        let mut suffix = self.upload.as_bytes().to_vec();
        suffix.extend_from_slice(&self.number.to_be_bytes());
        IcebergKey::Catalog {
            catalog: self.owner.table.catalog,
            scope: CatalogScope::MultipartPart,
            suffix,
        }
    }

    /// # Errors
    /// Rejects invalid part numbers, revisions and inconsistent physical bytes.
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.number == 0 || self.number > 10_000 || self.revision == 0 || self.modified_ms == 0 {
            return Err(ValidationError::Record);
        }
        self.stream.locations()?;
        Ok(())
    }

    #[must_use]
    pub fn length(&self) -> u64 {
        self.stream.length
    }

    #[must_use]
    pub fn etag(&self) -> &str {
        &self.stream.etag
    }

    #[must_use]
    pub fn selection_digest(&self) -> [u8; 32] {
        self.stream.selection_digest()
    }

    /// # Errors
    /// Rejects foreign sessions, tables, output identity reuse and independent limits.
    pub fn validate_for(&self, session: &MultipartSession) -> Result<(), ValidationError> {
        session.validate()?;
        self.validate_binding(session)
    }

    fn validate_binding(&self, session: &MultipartSession) -> Result<(), ValidationError> {
        self.validate()?;
        if self.upload != session.upload
            || self.owner.table != session.owner.table
            || self.owner.file == session.owner.file
            || self.number > session.limits.max_parts
            || self.length() > session.limits.max_part_bytes
        {
            return Err(ValidationError::Record);
        }
        Ok(())
    }
}

impl MultipartStreamPart {
    pub(super) fn locations(&self) -> Result<Vec<crowdb_protocol::chunkdb::rpc::Location>, ValidationError> {
        if self.etag.len() != 32 {
            return Err(ValidationError::Record);
        }
        super::content::decode_locations(&self.bytes, &self.etag, self.length)
    }

    pub(super) fn selection_digest(&self) -> [u8; 32] {
        let mut digest = Sha256::new();
        digest.update(self.length.to_le_bytes());
        digest.update(&self.bytes);
        digest.update(self.etag.as_bytes());
        digest.finalize().into()
    }
}
