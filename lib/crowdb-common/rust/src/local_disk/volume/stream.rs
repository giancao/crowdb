// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{corrupt, invalid, layout, Changes, InstanceId, LocalStore, LocalVolume};
use std::io;

impl LocalVolume {
    /// Committed metadata bytes. Holds the exact instance and byte boundary.
    /// # Errors
    /// Unknown instances and fenced media return an error.
    pub fn metadata_stream(&self, kind: LocalStore, id: InstanceId) -> io::Result<&[u8]> {
        Ok(&self.instance(kind, id)?.stream)
    }

    /// Append at the committed end, or replace the whole stream during compaction.
    /// Appends start on fresh immutable pages so they cannot tear an earlier
    /// committed sector. Both copies of the descriptor switch before reuse.
    /// # Errors
    /// Refuses stale lengths, insufficient metadata space and failed barriers.
    pub fn write_metadata_stream(
        &mut self,
        kind: LocalStore,
        id: InstanceId,
        expected_length: u64,
        replace: bool,
        bytes: &[u8],
    ) -> io::Result<()> {
        let i = self.writable(kind, id)?;
        if i.desc.stream_len != expected_length {
            return Err(invalid("metadata stream length changed"));
        }
        if bytes.is_empty() && !replace {
            return Ok(());
        }
        let mut next = i.desc.next()?;
        let table = kind.stream();
        let mut edit = Changes::default();
        if replace {
            edit.retired = table.pages(&self.arena, next.stream)?;
            next.stream = None;
            next.stream_len = 0;
        }
        let piece = self.arena.page_size() - layout::HEADER - 2 - table.key_bytes;
        for chunk in bytes.chunks(piece) {
            let pos = next.stream_len;
            next.stream_len = pos
                .checked_add(chunk.len() as u64)
                .ok_or_else(|| invalid("metadata stream length overflow"))?;
            match table.change(
                &mut self.arena,
                next.stream,
                &pos.to_be_bytes(),
                Some(chunk),
                &mut edit,
            ) {
                Ok(root) => next.stream = root,
                Err(e) => {
                    if !self.arena.pool.failed {
                        for p in edit.added {
                            self.arena.release_unit(p)?;
                        }
                    }
                    return Err(e);
                }
            }
        }
        self.finish_publication(&next, edit)?;
        let i = self
            .instances
            .get_mut(&(kind, id))
            .ok_or_else(|| corrupt("local instance disappeared"))?;
        if replace {
            i.stream.clear();
        }
        i.stream.extend(bytes);
        i.desc = next;
        Ok(())
    }
}
