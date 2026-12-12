use std::fmt;
use std::str::FromStr;

use crate::error::ValidationError;
use crate::key::{CatalogId, NamespaceId, StorageTablePath, TableId};

pub const MAX_OBJECT_KEY_BYTES: usize = 1024;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct TableLocation {
    pub storage_namespace: NamespaceId,
    pub catalog: CatalogId,
    pub table: TableId,
}

impl TableLocation {
    #[must_use]
    pub fn bucket(self) -> String {
        super::NATIVE_ICEBERG_BUCKET.to_owned()
    }

    #[must_use]
    pub fn object_prefix(self) -> String {
        self.storage_path().to_string()
    }

    #[must_use]
    pub const fn storage_path(self) -> StorageTablePath {
        StorageTablePath {
            catalog: self.catalog,
            storage_namespace: self.storage_namespace,
            table: self.table,
        }
    }

    /// # Errors
    /// Rejects keys outside this table or keys that cannot be represented exactly.
    pub fn file(self, relative_key: &str) -> Result<FileLocation, ValidationError> {
        super::validate_native_relative_key(relative_key)?;
        Ok(FileLocation {
            table: self,
            relative_key: relative_key.to_owned(),
        })
    }
}

impl fmt::Display for TableLocation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "s3://{}/{}", self.bucket(), self.object_prefix())
    }
}

impl FromStr for TableLocation {
    type Err = ValidationError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let body = value.strip_prefix("s3://").ok_or(ValidationError::Key)?;
        let (bucket, prefix) = body.split_once('/').ok_or(ValidationError::Key)?;
        if bucket != super::NATIVE_ICEBERG_BUCKET {
            return Err(ValidationError::Key);
        }
        StorageTablePath::from_prefix(prefix).map(Self::from)
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct FileLocation {
    table: TableLocation,
    relative_key: String,
}

impl FileLocation {
    /// # Errors
    /// Rejects noncanonical identity components and escaping or oversized keys.
    pub fn from_object_key(bucket: &str, key: &str) -> Result<Self, ValidationError> {
        if key.len() > MAX_OBJECT_KEY_BYTES {
            return Err(ValidationError::KeyTooLarge);
        }
        if bucket != super::NATIVE_ICEBERG_BUCKET {
            return Err(ValidationError::Key);
        }
        let (table, relative) = StorageTablePath::split_object_key(key)?;
        TableLocation::from(table).file(relative)
    }

    #[must_use]
    pub const fn table(&self) -> TableLocation {
        self.table
    }

    #[must_use]
    pub fn relative_key(&self) -> &str {
        &self.relative_key
    }

    #[must_use]
    pub fn object_key(&self) -> String {
        format!("{}{}", self.table.object_prefix(), self.relative_key)
    }
}

impl From<StorageTablePath> for TableLocation {
    fn from(path: StorageTablePath) -> Self {
        Self {
            catalog: path.catalog,
            storage_namespace: path.storage_namespace,
            table: path.table,
        }
    }
}

impl fmt::Display for FileLocation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}{}", self.table, self.relative_key)
    }
}

impl FromStr for FileLocation {
    type Err = ValidationError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value.len() > 5 + super::NATIVE_ICEBERG_BUCKET.len() + 1 + MAX_OBJECT_KEY_BYTES {
            return Err(ValidationError::KeyTooLarge);
        }
        let body = value.strip_prefix("s3://").ok_or(ValidationError::Key)?;
        let (bucket, key) = body.split_once('/').ok_or(ValidationError::Key)?;
        Self::from_object_key(bucket, key)
    }
}

pub(crate) fn validate_relative_key(key: &str) -> Result<(), ValidationError> {
    if key.len() > MAX_OBJECT_KEY_BYTES - StorageTablePath::PREFIX_BYTES {
        return Err(ValidationError::KeyTooLarge);
    }
    if key.is_empty()
        || key.starts_with('/')
        || key
            .chars()
            .any(|character| character.is_control() || matches!(character, '\\' | '?' | '#'))
        || key.split('/').any(|segment| matches!(segment, "." | ".."))
    {
        return Err(ValidationError::Key);
    }
    Ok(())
}
