// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{
    frame_error, FramePrefixScanner, FrameScanBatch, FrameScanError, FrameScanStop, MAX_FRAME_SCAN_EXTENTS,
    MAX_FRAME_SCAN_INPUT_BYTES,
};
use crate::frame::{parsing::frame_lengths_from_prefix, FrameError, FRAME_HEADER_PREFIX_BYTES};

impl FramePrefixScanner {
    /// Parses at most a 1 MiB input window and emits at most 1,024 complete
    /// extents. Resume unconsumed bytes at the returned contiguous input offset.
    /// # Errors
    /// Rejects invalid bounds/budgets and gaps, and anything that is not a
    /// frame of this chunk before the required end. Past the required end such
    /// bytes end the prefix instead, with the `NotOfChunk` stop.
    /// Discard the scanner after any error; a partial failed observation is invalid.
    pub fn push(
        &mut self,
        offset: u64,
        input: &[u8],
        max_extents: usize,
    ) -> Result<FrameScanBatch, FrameScanError> {
        self.push_with_encoded_ranges(offset, input, max_extents, |_| {})
    }

    /// Reports the input ranges consumed as encoded frame bytes, including CRC.
    /// Opaque allocation padding is skipped. Ranges can belong to a partial frame;
    /// use them as evidence only after confirming the complete prefix.
    ///
    /// # Errors
    /// Returns the same errors as [`Self::push`].
    pub fn push_with_encoded_ranges(
        &mut self,
        offset: u64,
        input: &[u8],
        max_extents: usize,
        mut encoded: impl FnMut(std::ops::Range<usize>),
    ) -> Result<FrameScanBatch, FrameScanError> {
        if self.stop == FrameScanStop::Failed {
            return Err(FrameScanError::FailedObservation);
        }
        let result = self.push_input(offset, input, max_extents, &mut encoded);
        if result.is_err() {
            self.stop = FrameScanStop::Failed;
        }
        result
    }

    fn push_input(
        &mut self,
        offset: u64,
        input: &[u8],
        max_extents: usize,
        encoded_range: &mut impl FnMut(std::ops::Range<usize>),
    ) -> Result<FrameScanBatch, FrameScanError> {
        let input_len = u64::try_from(input.len()).map_err(|_| FrameScanError::InvalidBounds)?;
        if max_extents == 0
            || max_extents > MAX_FRAME_SCAN_EXTENTS
            || input.len() > MAX_FRAME_SCAN_INPUT_BYTES
            || offset
                .checked_add(input_len)
                .map_or(true, |end| end > self.config.physical_limit)
        {
            return Err(FrameScanError::InvalidBounds);
        }
        if offset != self.input_end {
            return Err(FrameScanError::OutOfOrder);
        }
        let mut result = FrameScanBatch {
            consumed: 0,
            extents: Vec::new(),
        };
        while result.consumed < input.len()
            && result.extents.len() < max_extents
            && self.stop == FrameScanStop::Running
        {
            if self.skip_alignment_padding(input.len(), &mut result.consumed) {
                continue;
            }
            if self.buffer.is_empty() {
                self.buffer_start = self.input_end;
            }
            self.copy_scan_input(
                input,
                &mut result.consumed,
                FRAME_HEADER_PREFIX_BYTES,
                encoded_range,
            );
            if self.buffer.len() < FRAME_HEADER_PREFIX_BYTES {
                break;
            }
            let frame_start = self.buffer_start;
            let (encoded, physical) = match frame_lengths_from_prefix(&self.buffer) {
                Ok(length) => length,
                Err(error) => {
                    self.end_before_foreign_bytes(frame_start, error)?;
                    break;
                }
            };
            if physical as u64 > self.config.physical_limit - frame_start {
                self.end_before_foreign_bytes(frame_start, FrameError::InvalidRegionLength)?;
                break;
            }
            self.copy_scan_input(input, &mut result.consumed, encoded, encoded_range);
            if self.buffer.len() < encoded {
                break;
            }
            // Observe the full allocation before publishing it, without copying opaque padding.
            let end = frame_start + physical as u64;
            let skipped = (end - self.input_end).min((input.len() - result.consumed) as u64);
            self.input_end += skipped;
            result.consumed += usize::try_from(skipped).expect("bounded input window");
            if self.input_end < end {
                break;
            }
            let mut bytes = std::mem::take(&mut self.buffer);
            let extent = match self.accept_scan_frame(frame_start, &bytes) {
                Ok(extent) => extent,
                // Arithmetic on the scan's own bounds is not about the bytes.
                Err(FrameScanError::Frame { offset, source }) if source != FrameError::LengthOverflow => {
                    self.end_before_foreign_bytes(offset, source)?;
                    break;
                }
                Err(error) => return Err(error),
            };
            bytes.clear();
            self.buffer = bytes;
            if let Some(extent) = extent {
                result.extents.push(extent);
            }
        }
        Ok(result)
    }

    /// Tree pack members start at unit boundaries. Their external padding is opaque.
    fn skip_alignment_padding(&mut self, available: usize, consumed: &mut usize) -> bool {
        let align = self.external_alignment;
        if align == 0 || self.frames_parsed == 0 || !self.buffer.is_empty() || self.input_end % align == 0 {
            return false;
        }
        let to_boundary = align - self.input_end % align;
        let count = (available - *consumed).min(usize::try_from(to_boundary).unwrap_or(usize::MAX));
        *consumed += count;
        self.input_end += count as u64;
        if self.input_end % align == 0 {
            self.physical_end = self.input_end;
        }
        true
    }

    /// What starts at `offset` is not a frame of this chunk: `source` says
    /// why. Only a frame whose checksum and chunk id both match is the
    /// chunk's data, and a block is not cleared between owners, so past the
    /// required end this is where the chunk's data ends. Before the required
    /// end it means data the chunk confirmed is not on this replica.
    fn end_before_foreign_bytes(&mut self, offset: u64, source: FrameError) -> Result<(), FrameScanError> {
        if self.physical_end < self.config.required_end {
            return Err(frame_error(offset, source));
        }
        self.stop = FrameScanStop::NotOfChunk;
        Ok(())
    }

    fn copy_scan_input(
        &mut self,
        input: &[u8],
        consumed: &mut usize,
        target: usize,
        encoded_range: &mut impl FnMut(std::ops::Range<usize>),
    ) {
        let count = target
            .saturating_sub(self.buffer.len())
            .min(input.len() - *consumed);
        let range = *consumed..*consumed + count;
        self.buffer.extend_from_slice(&input[range.clone()]);
        encoded_range(range);
        *consumed += count;
        self.input_end += count as u64;
    }
}
