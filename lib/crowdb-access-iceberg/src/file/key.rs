use crate::key::{StorageKey, TableStorageKey, TableStorageScope};

use super::FileLocation;

#[must_use]
pub fn canonical_file_key(location: &FileLocation) -> StorageKey {
    StorageKey::NativeTable(TableStorageKey {
        table: location.table().storage_path(),
        scope: TableStorageScope::File,
        suffix: location.relative_key().to_owned(),
    })
}
