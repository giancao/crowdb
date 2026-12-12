use crowdb_protocol::iceberg_fb::{FBFileIdentity, FBFileIdentityArgs};
use flatbuffers::{FlatBufferBuilder, WIPOffset};

use crate::error::ValidationError;
use crate::file::{FileIdentity, TableLocation};
use crate::key::{CatalogId, FileId, NamespaceId, TableId};

pub(super) fn encode_owner<'buffer>(
    builder: &mut FlatBufferBuilder<'buffer>,
    owner: FileIdentity,
) -> WIPOffset<FBFileIdentity<'buffer>> {
    let catalog = builder.create_vector(owner.table.catalog.as_bytes());
    let table_id = builder.create_vector(owner.table.table.as_bytes());
    let file_id = builder.create_vector(owner.file.as_bytes());
    let storage_namespace = builder.create_vector(owner.table.storage_namespace.as_bytes());
    FBFileIdentity::create(
        builder,
        &FBFileIdentityArgs {
            catalog: Some(catalog),
            table_id: Some(table_id),
            file_id: Some(file_id),
            storage_namespace: Some(storage_namespace),
        },
    )
}

pub(super) fn decode_owner(value: FBFileIdentity<'_>) -> Result<FileIdentity, ValidationError> {
    Ok(FileIdentity {
        table: TableLocation {
            storage_namespace: NamespaceId::from_bytes(
                value.storage_namespace().ok_or(ValidationError::Record)?.bytes(),
            )?,
            catalog: CatalogId::from_bytes(value.catalog().bytes())?,
            table: TableId::from_bytes(value.table_id().bytes())?,
        },
        file: FileId::from_bytes(value.file_id().bytes())?,
    })
}
