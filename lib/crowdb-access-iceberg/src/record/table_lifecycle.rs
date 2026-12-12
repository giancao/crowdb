use crate::{error::ValidationError, table::TablePurgeTask};
use crowdb_protocol::iceberg_fb::{FBTablePurgeTask, FBTablePurgeTaskArgs};
use flatbuffers::{FlatBufferBuilder, WIPOffset};

pub(super) fn encode_purge<'buffer>(
    builder: &mut FlatBufferBuilder<'buffer>,
    task: &TablePurgeTask,
) -> Result<WIPOffset<FBTablePurgeTask<'buffer>>, ValidationError> {
    task.validate()?;
    let head = super::table::encode_head(builder, &task.head)?;
    Ok(FBTablePurgeTask::create(
        builder,
        &FBTablePurgeTaskArgs {
            activation_epoch: task.activation_epoch,
            head: Some(head),
            dropped_ms: task.dropped_ms,
        },
    ))
}

pub(super) fn decode_purge(value: FBTablePurgeTask<'_>) -> Result<TablePurgeTask, ValidationError> {
    let task = TablePurgeTask {
        activation_epoch: value.activation_epoch(),
        head: super::table::decode_head(value.head())?,
        dropped_ms: value.dropped_ms(),
    };
    task.validate()?;
    Ok(task)
}
