use crate::{
    error::ValidationError,
    key::{CatalogScope, IcebergKey},
    table::{TableHead, TableLifecycle},
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TablePurgeTask {
    pub activation_epoch: u64,
    pub head: TableHead,
    pub dropped_ms: u64,
}

impl TablePurgeTask {
    pub(crate) fn predecessor(&self) -> Result<TableHead, ValidationError> {
        self.validate()?;
        let mut head = self.head.clone();
        head.lifecycle = TableLifecycle::Ready;
        head.pending_operation = None;
        head.operation_fence = head
            .operation_fence
            .checked_sub(1)
            .ok_or(ValidationError::Record)?;
        head.validate()?;
        Ok(head)
    }

    #[must_use]
    pub fn key(&self) -> IcebergKey {
        let mut suffix = self.head.table.as_bytes().to_vec();
        suffix.extend_from_slice(&self.head.generation.to_be_bytes());
        suffix.extend_from_slice(self.head.metadata_file.as_bytes());
        IcebergKey::Catalog {
            catalog: self.head.catalog,
            scope: CatalogScope::Reclamation,
            suffix,
        }
    }

    /// # Errors
    /// Rejects tasks not bound to a tombstoned table and an activation epoch.
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.head.validate()?;
        if self.activation_epoch == 0 || self.head.lifecycle != TableLifecycle::Tombstone {
            return Err(ValidationError::Record);
        }
        Ok(())
    }
}
