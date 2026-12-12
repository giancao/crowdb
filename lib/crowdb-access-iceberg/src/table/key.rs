use crate::{
    error::ValidationError,
    key::{CatalogId, CatalogScope, IcebergKey, NameSuffix, NamespaceId},
};

#[must_use]
pub fn storage_head_key(location: crate::file::TableLocation) -> crate::key::StorageKey {
    crate::key::StorageKey::NativeTable(crate::key::TableStorageKey {
        table: location.storage_path(),
        scope: crate::key::TableStorageScope::Head,
        suffix: String::new(),
    })
}

/// # Errors
/// Rejects unrepresentable names before encoding the namespace-qualified key.
pub fn name_key(
    catalog: CatalogId,
    namespace: NamespaceId,
    name: &str,
) -> Result<IcebergKey, ValidationError> {
    Ok(IcebergKey::Catalog {
        catalog,
        scope: CatalogScope::TableName,
        suffix: NameSuffix {
            parent: Some(namespace),
            name,
        }
        .encode()?,
    })
}
