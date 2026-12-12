use crowdb_protocol::iceberg_fb::{FBMultipartCompletion, FBMultipartCompletionArgs};
use flatbuffers::{FlatBufferBuilder, WIPOffset};

use crate::error::ValidationError;
use crate::file::{AssemblyProgress, MultipartCompletion};
use crate::record::payload::{decode_reference, encode_reference};

pub(super) fn encode<'buffer>(
    builder: &mut FlatBufferBuilder<'buffer>,
    value: &MultipartCompletion,
) -> Result<WIPOffset<FBMultipartCompletion<'buffer>>, ValidationError> {
    let selection = encode_reference(builder, &value.selection)?;
    let progress = &value.progress;
    let publication = value
        .publication
        .as_ref()
        .map(|reference| encode_reference(builder, reference))
        .transpose()?;
    Ok(FBMultipartCompletion::create(
        builder,
        &FBMultipartCompletionArgs {
            selection: Some(selection),
            selected_parts: value.selected_parts,
            next_part: progress.next_part,
            completed_bytes: progress.completed_bytes,
            candidate: None,
            publication,
            ..Default::default()
        },
    ))
}

pub(super) fn decode(value: FBMultipartCompletion<'_>) -> Result<MultipartCompletion, ValidationError> {
    let selection = decode_reference(value.selection())?;
    if value.candidate().is_some()
        || value.retired_part_offset() != 0
        || value.retired_writer().is_some()
        || value.retired_active().is_some()
        || value.retired_part_digest().is_some()
    {
        return Err(ValidationError::Record);
    }
    let progress = AssemblyProgress {
        selection: selection.digest,
        next_part: value.next_part(),
        completed_bytes: value.completed_bytes(),
    };
    Ok(MultipartCompletion {
        selection,
        selected_parts: value.selected_parts(),
        progress,
        publication: value.publication().map(decode_reference).transpose()?,
    })
}
