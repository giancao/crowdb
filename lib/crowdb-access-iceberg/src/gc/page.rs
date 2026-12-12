use crate::{
    error::ValidationError,
    key::{CatalogId, CatalogScope, FileId, IcebergKey, OperationId},
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GcPage {
    pub catalog: CatalogId,
    pub task: OperationId,
    pub kind: u8,
    pub sequence: u64,
    pub entries: Vec<Vec<u8>>,
}

impl GcPage {
    // Proof leaves are durable payloads. Keep their catalog and file identities
    // in the original framing independently of the public storage-key decoder.
    pub(super) fn file_entry(catalog: CatalogId, file: FileId) -> Vec<u8> {
        let mut entry = b"ICE\0\x01\x01".to_vec();
        entry.extend_from_slice(catalog.as_bytes());
        entry.push(5);
        entry.extend_from_slice(file.as_bytes());
        entry
    }

    pub(super) fn leaf_file(&self) -> Result<FileId, ValidationError> {
        let [entry] = self.entries.as_slice() else {
            return Err(ValidationError::Record);
        };
        let file = FileId::from_bytes(entry.get(23..).ok_or(ValidationError::Record)?)?;
        if *entry != Self::file_entry(self.catalog, file) {
            return Err(ValidationError::IdentityMismatch);
        }
        Ok(file)
    }

    #[must_use]
    pub fn key(&self) -> IcebergKey {
        let mut suffix = self.task.as_bytes().to_vec();
        suffix.push(self.kind);
        suffix.extend_from_slice(&self.sequence.to_be_bytes());
        IcebergKey::Catalog {
            catalog: self.catalog,
            scope: CatalogScope::GcPage,
            suffix,
        }
    }

    /// # Errors
    /// Rejects oversized, empty or unordered pages and foreign file keys.
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.kind > 3
            || self.entries.is_empty()
            || self.entries.len() > 256
            || self.entries.iter().map(Vec::len).sum::<usize>() > 48 * 1024
            || self.entries.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(ValidationError::Record);
        }
        if self.kind == 0
            && self.sequence == 0
            && self.entries.first().and_then(|entry| entry.get(22)) == Some(&5)
        {
            return self.leaf_file().map(|_| ());
        }
        for entry in &self.entries {
            match IcebergKey::decode(entry)? {
                IcebergKey::Catalog { catalog, .. } if catalog == self.catalog => {}
                _ => return Err(ValidationError::IdentityMismatch),
            }
        }
        Ok(())
    }
}
