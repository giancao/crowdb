// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Logical-range validity bitmap carried by bitmap strips.
//!
//! One bit covers `bitmap_unit_bytes` of a strip's logical data capacity.
//! Bit `i` lives in byte `i / 8` at position `i % 8`.

/// Default granularity for bitmap chunks, including Tree metadata.
pub const BITMAP_UNIT_BYTES: u32 = 4096;

/// Coarse granularity for Shared object chunks.
pub const SHARED_COARSE_UNIT_BYTES: u32 = 32 * 1024;

/// Maximum logical bitmap units allowed in one Shared data chunk, capping the
/// whole-chunk raw bitmap and compacted `stored_bitmap` total at 1 KiB.
pub const MAX_SHARED_BITMAP_UNITS: u32 = 8_192;

/// Maximum logical byte capacity of a Shared data chunk for `unit_bytes`.
#[must_use]
pub const fn max_shared_chunk_bytes(unit_bytes: u32) -> u64 {
    MAX_SHARED_BITMAP_UNITS as u64 * unit_bytes as u64
}

/// Maximum logical capacity in KiB of a Shared data chunk for `unit_bytes`.
#[must_use]
pub const fn max_shared_chunk_kb(unit_bytes: u32) -> u32 {
    MAX_SHARED_BITMAP_UNITS.saturating_mul(unit_bytes / 1024)
}

/// Returns whether `unit_bytes` is a granularity new bitmap chunks may select.
#[must_use]
pub const fn is_supported_unit(unit_bytes: u32) -> bool {
    matches!(unit_bytes, BITMAP_UNIT_BYTES | SHARED_COARSE_UNIT_BYTES)
}

/// Number of bits covering a strip of `capacity_kb`, or `None` when the
/// capacity is not a whole number of units.
#[must_use]
pub fn bit_count(capacity_kb: u32, unit_bytes: u32) -> Option<u32> {
    if unit_bytes == 0 {
        return None;
    }
    let capacity_bytes = u64::from(capacity_kb) * 1024;
    if capacity_bytes % u64::from(unit_bytes) != 0 {
        return None;
    }
    u32::try_from(capacity_bytes / u64::from(unit_bytes)).ok()
}

/// An all-zero bitmap for a newly allocated strip.
#[must_use]
pub fn zeroed(capacity_kb: u32, unit_bytes: u32) -> Option<Vec<u8>> {
    bit_count(capacity_kb, unit_bytes).map(|bits| vec![0; (bits as usize).div_ceil(8)])
}

/// Returns whether `bitmap` has exactly the length required by the geometry
/// and no bit set beyond the last unit.
#[must_use]
pub fn is_well_formed(bitmap: &[u8], capacity_kb: u32, unit_bytes: u32) -> bool {
    let Some(bits) = bit_count(capacity_kb, unit_bytes) else {
        return false;
    };
    let bits = bits as usize;
    if bitmap.len() != bits.div_ceil(8) {
        return false;
    }
    let tail = bits % 8;
    tail == 0 || bitmap.last().map_or(true, |last| last >> tail == 0)
}

/// Rounds `value` up to the next multiple of `unit_bytes`; a zero unit means
/// the chunk has no bitmap and nothing is aligned.
#[must_use]
pub const fn align_up(value: u64, unit_bytes: u32) -> u64 {
    if unit_bytes == 0 {
        return value;
    }
    let unit = unit_bytes as u64;
    value.div_ceil(unit) * unit
}

/// Sets the bits covering `[start, end)` within one strip's logical range.
/// Offsets are relative to the strip start and must be unit-aligned and
/// inside the bitmap; returns false without changing anything otherwise.
pub fn set_range(bitmap: &mut [u8], unit_bytes: u32, start: u64, end: u64) -> bool {
    if unit_bytes == 0 || start > end {
        return false;
    }
    let unit = u64::from(unit_bytes);
    if start % unit != 0 || end % unit != 0 || end / unit > bitmap.len() as u64 * 8 {
        return false;
    }
    for bit in start / unit..end / unit {
        bitmap[(bit / 8) as usize] |= 1 << (bit % 8);
    }
    true
}

/// Marks every bitmap unit touched by the chunk-logical byte range
/// `[start, end)` as written. Strips without a bitmap are skipped, so the call
/// is a no-op for chunks that have none. Only the given range is touched:
/// bits outside it keep their value, which preserves earlier range clears.
pub fn mark_written(chunk: &mut crate::chunkdb::rpc::Chunk, start: u64, end: u64) {
    let unit = u64::from(chunk.bitmap_unit_bytes);
    if unit == 0 || start >= end {
        return;
    }
    for strip in &mut chunk.strips {
        let strip_start = u64::from(strip.chunk_offset) * 1024;
        let strip_end = strip_start + u64::from(strip.capacity) * 1024;
        let (from, to) = (start.max(strip_start), end.min(strip_end));
        if from >= to || strip.usage_bitmap.is_empty() {
            continue;
        }
        let first = (from - strip_start) / unit;
        let last = (to - strip_start)
            .div_ceil(unit)
            .min(strip.usage_bitmap.len() as u64 * 8);
        for bit in first..last {
            strip.usage_bitmap[(bit / 8) as usize] |= 1 << (bit % 8);
        }
    }
}

/// Advances the exact byte cursor and marks newly reached units. The unit
/// containing an earlier partial checkpoint was already marked and may since
/// have been retired by its owner.
pub fn confirm_written(chunk: &mut crate::chunkdb::rpc::Chunk, end: u64) {
    if end > chunk.acknowledged_cursor {
        let start = align_up(chunk.acknowledged_cursor, chunk.bitmap_unit_bytes);
        mark_written(chunk, start, end);
        chunk.acknowledged_cursor = end;
    }
}

/// Moves validity bits from `old` strips to `replacement` strips that cover
/// the same logical range with a different grouping, such as eight mirror
/// strips replaced by one EC strip. Returns false when either side does not
/// match the bitmap geometry or the ranges differ in size.
pub fn carry_over(
    old: &[crate::chunkdb::rpc::ChunkStrip],
    replacement: &mut [crate::chunkdb::rpc::ChunkStrip],
    unit_bytes: u32,
) -> bool {
    let mut bits = Vec::new();
    for strip in old {
        if !is_well_formed(&strip.usage_bitmap, strip.capacity, unit_bytes) {
            return false;
        }
        let count = bit_count(strip.capacity, unit_bytes).unwrap_or(0) as usize;
        bits.extend((0..count).map(|bit| strip.usage_bitmap[bit / 8] >> (bit % 8) & 1 == 1));
    }
    let mut next = 0;
    for strip in replacement.iter_mut() {
        let Some(count) = bit_count(strip.capacity, unit_bytes) else {
            return false;
        };
        let count = count as usize;
        if next + count > bits.len() {
            return false;
        }
        let mut bitmap = vec![0_u8; count.div_ceil(8)];
        for (bit, set) in bits[next..next + count].iter().enumerate() {
            if *set {
                bitmap[bit / 8] |= 1 << (bit % 8);
            }
        }
        strip.usage_bitmap = bitmap;
        next += count;
    }
    next == bits.len()
}

/// Layout equality that ignores validity bits, which change independently of
/// the physical layout a replacement request describes.
#[must_use]
pub fn same_layout(
    left: &[crate::chunkdb::rpc::ChunkStrip],
    right: &[crate::chunkdb::rpc::ChunkStrip],
) -> bool {
    left.len() == right.len()
        && left.iter().zip(right).all(|(left, right)| {
            let mut left = left.clone();
            left.usage_bitmap.clone_from(&right.usage_bitmap);
            left == *right
        })
}

/// Clears every bitmap unit inside the unit-aligned chunk-logical range
/// `[start, end)`. Returns whether any bit changed, so a repeated clear is a
/// detectable no-op. Strips without a bitmap are skipped.
pub fn clear_range(chunk: &mut crate::chunkdb::rpc::Chunk, start: u64, end: u64) -> bool {
    let unit_u32 = chunk.bitmap_unit_bytes;
    let unit = u64::from(unit_u32);
    if unit == 0 || start >= end {
        return false;
    }
    let mut changed = false;
    for strip in &mut chunk.strips {
        let Some((strip_start, strip_end)) = strip_logical_bytes(strip, unit_u32) else {
            continue;
        };
        let (from, to) = (start.max(strip_start), end.min(strip_end));
        if from >= to || strip.usage_bitmap.is_empty() {
            continue;
        }
        if is_compacted(strip) {
            let Ok(first_rel) = u32::try_from((from - strip_start) / unit) else {
                continue;
            };
            let last_rel = u32::try_from((to - strip_start).div_ceil(unit))
                .unwrap_or(strip.logical_unit_count)
                .min(strip.logical_unit_count);
            let mut phys = rank_ones(&strip.stored_bitmap, first_rel);
            let max_phys = u32::try_from(strip.usage_bitmap.len())
                .unwrap_or(u32::MAX)
                .saturating_mul(8);
            for rel in first_rel..last_rel {
                if !bit_is_set(&strip.stored_bitmap, rel) {
                    continue;
                }
                if phys < max_phys {
                    let (byte, mask) = ((phys / 8) as usize, 1_u8 << (phys % 8));
                    changed |= strip.usage_bitmap[byte] & mask != 0;
                    strip.usage_bitmap[byte] &= !mask;
                }
                phys = phys.saturating_add(1);
            }
        } else {
            let first = (from - strip_start) / unit;
            let last = (to - strip_start)
                .div_ceil(unit)
                .min(strip.usage_bitmap.len() as u64 * 8);
            for bit in first..last {
                let (byte, mask) = ((bit / 8) as usize, 1_u8 << (bit % 8));
                changed |= strip.usage_bitmap[byte] & mask != 0;
                strip.usage_bitmap[byte] &= !mask;
            }
        }
    }
    changed
}

/// Returns whether a strip carries compacted logical-to-physical metadata.
#[must_use]
pub fn is_compacted(strip: &crate::chunkdb::rpc::ChunkStrip) -> bool {
    strip.logical_unit_count != 0 || !strip.stored_bitmap.is_empty()
}

/// Returns the chunk-logical byte interval `[start, end)` covered by `strip`.
#[must_use]
pub fn strip_logical_bytes(strip: &crate::chunkdb::rpc::ChunkStrip, unit_bytes: u32) -> Option<(u64, u64)> {
    let start = u64::from(strip.chunk_offset).checked_mul(1024)?;
    let len = if is_compacted(strip) {
        if unit_bytes == 0 || strip.logical_unit_count == 0 || start % u64::from(unit_bytes) != 0 {
            return None;
        }
        u64::from(strip.logical_unit_count).checked_mul(u64::from(unit_bytes))?
    } else {
        u64::from(strip.capacity).checked_mul(1024)?
    };
    Some((start, start.checked_add(len)?))
}

/// Total number of set bits in `bitmap`.
#[must_use]
pub fn popcount(bitmap: &[u8]) -> u32 {
    bitmap.iter().map(|byte| byte.count_ones()).sum()
}

/// Returns whether bit `index` is set in `bitmap`.
#[must_use]
pub fn bit_is_set(bitmap: &[u8], index: u32) -> bool {
    bitmap
        .get((index / 8) as usize)
        .is_some_and(|byte| (byte >> (index % 8)) & 1 != 0)
}

/// Counts set bits strictly before bit `before` in `bitmap`.
#[must_use]
pub fn rank_ones(bitmap: &[u8], before: u32) -> u32 {
    let full_bytes = ((before / 8) as usize).min(bitmap.len());
    let mut count: u32 = bitmap[..full_bytes].iter().map(|byte| byte.count_ones()).sum();
    let rem = before % 8;
    if rem != 0 {
        if let Some(&byte) = bitmap.get(full_bytes) {
            let mask = (1_u8 << rem) - 1;
            count += (byte & mask).count_ones();
        }
    }
    count
}

/// Returns the bit index of the `nth` (`0`-based) set bit in `bitmap`.
#[must_use]
pub fn select_one(bitmap: &[u8], mut nth: u32) -> Option<u32> {
    for (byte_index, &byte) in bitmap.iter().enumerate() {
        let ones = byte.count_ones();
        if nth < ones {
            let mut remaining = byte;
            while nth > 0 {
                remaining &= remaining - 1;
                nth -= 1;
            }
            return u32::try_from(byte_index)
                .ok()
                .and_then(|idx| idx.checked_mul(8))
                .and_then(|base| base.checked_add(remaining.trailing_zeros()));
        }
        nth -= ones;
    }
    None
}

/// Validates a strip's compacted `stored_bitmap`, `sealed_length`, and physical
/// `usage_bitmap`. Returns `true` for uncompacted strips.
#[must_use]
pub fn is_compacted_strip_well_formed(strip: &crate::chunkdb::rpc::ChunkStrip, unit_bytes: u32) -> bool {
    if !is_compacted(strip) {
        return true;
    }
    if unit_bytes == 0 || unit_bytes % 1024 != 0 || strip.logical_unit_count == 0 {
        return false;
    }
    if u64::from(strip.chunk_offset) * 1024 % u64::from(unit_bytes) != 0 {
        return false;
    }
    if strip_logical_bytes(strip, unit_bytes).is_none() {
        return false;
    }
    let count = strip.logical_unit_count as usize;
    if strip.stored_bitmap.len() != count.div_ceil(8) {
        return false;
    }
    let tail = count % 8;
    if tail != 0 && strip.stored_bitmap.last().is_some_and(|last| last >> tail != 0) {
        return false;
    }
    if !bit_is_set(&strip.stored_bitmap, 0) || !bit_is_set(&strip.stored_bitmap, strip.logical_unit_count - 1)
    {
        return false;
    }
    let stored_units = popcount(&strip.stored_bitmap);
    let Some(cap_units) = bit_count(strip.capacity, unit_bytes) else {
        return false;
    };
    if stored_units == 0 || stored_units > cap_units {
        return false;
    }
    let expected_sealed_kb = stored_units.checked_mul(unit_bytes / 1024);
    if expected_sealed_kb != Some(strip.sealed_length) {
        return false;
    }
    if !is_well_formed(&strip.usage_bitmap, strip.capacity, unit_bytes) {
        return false;
    }
    rank_ones(&strip.usage_bitmap, stored_units) == popcount(&strip.usage_bitmap)
}

/// Translates a chunk-logical byte range `[start, end)` fully contained within
/// `strip` into a contiguous physical byte interval `(phys_start, phys_end)`
/// inside `strip`. Returns `None` if any covered unit was removed during
/// compaction or the geometry is invalid.
#[must_use]
pub fn logical_range_to_physical(
    strip: &crate::chunkdb::rpc::ChunkStrip,
    unit_bytes: u32,
    start: u64,
    end: u64,
) -> Option<(u64, u64)> {
    if start >= end {
        return None;
    }
    let (logical_start, logical_end) = strip_logical_bytes(strip, unit_bytes)?;
    if start < logical_start || end > logical_end {
        return None;
    }
    if !is_compacted(strip) {
        return Some((start - logical_start, end - logical_start));
    }
    if !is_compacted_strip_well_formed(strip, unit_bytes) {
        return None;
    }
    let unit = u64::from(unit_bytes);
    let first_rel = u32::try_from((start - logical_start) / unit).ok()?;
    let last_rel = u32::try_from((end - 1 - logical_start) / unit).ok()?;
    let needed = last_rel.checked_sub(first_rel)?.checked_add(1)?;
    let phys_first = rank_ones(&strip.stored_bitmap, first_rel);
    let phys_after = rank_ones(&strip.stored_bitmap, last_rel.checked_add(1)?);
    if phys_after.checked_sub(phys_first) != Some(needed) {
        return None;
    }
    let phys_start = u64::from(phys_first)
        .checked_mul(unit)?
        .checked_add((start - logical_start) % unit)?;
    let phys_end = phys_start.checked_add(end - start)?;
    Some((phys_start, phys_end))
}

/// Returns the chunk-logical unit index for physical unit `phys_unit` of `strip`.
#[must_use]
pub fn physical_unit_to_logical(
    strip: &crate::chunkdb::rpc::ChunkStrip,
    unit_bytes: u32,
    phys_unit: u32,
) -> Option<u32> {
    let (logical_start, _) = strip_logical_bytes(strip, unit_bytes)?;
    if unit_bytes == 0 || logical_start % u64::from(unit_bytes) != 0 {
        return None;
    }
    let base_unit = u32::try_from(logical_start / u64::from(unit_bytes)).ok()?;
    if !is_compacted(strip) {
        let cap_units = bit_count(strip.capacity, unit_bytes)?;
        return (phys_unit < cap_units)
            .then(|| base_unit.checked_add(phys_unit))
            .flatten();
    }
    let rel = select_one(&strip.stored_bitmap, phys_unit)?;
    base_unit.checked_add(rel)
}

/// Collects the sorted chunk-logical unit indices currently marked live in `strip`.
#[must_use]
pub fn strip_live_logical_units(
    strip: &crate::chunkdb::rpc::ChunkStrip,
    unit_bytes: u32,
) -> Option<Vec<u32>> {
    let (logical_start, _) = strip_logical_bytes(strip, unit_bytes)?;
    if unit_bytes == 0 || logical_start % u64::from(unit_bytes) != 0 {
        return None;
    }
    let base_unit = u32::try_from(logical_start / u64::from(unit_bytes)).ok()?;
    if !is_compacted(strip) {
        if !is_well_formed(&strip.usage_bitmap, strip.capacity, unit_bytes) {
            return None;
        }
        let total = bit_count(strip.capacity, unit_bytes)?;
        let mut units = Vec::with_capacity(popcount(&strip.usage_bitmap) as usize);
        for rel in 0..total {
            if bit_is_set(&strip.usage_bitmap, rel) {
                units.push(base_unit.checked_add(rel)?);
            }
        }
        return Some(units);
    }
    if !is_compacted_strip_well_formed(strip, unit_bytes) {
        return None;
    }
    let mut units = Vec::with_capacity(popcount(&strip.usage_bitmap) as usize);
    let mut phys = 0_u32;
    for rel in 0..strip.logical_unit_count {
        if !bit_is_set(&strip.stored_bitmap, rel) {
            continue;
        }
        if bit_is_set(&strip.usage_bitmap, phys) {
            units.push(base_unit.checked_add(rel)?);
        }
        phys = phys.checked_add(1)?;
    }
    Some(units)
}

/// Builds `(chunk_offset_kb, logical_unit_count, stored_bitmap)` from a
/// non-empty, strictly increasing list of chunk-logical unit indices.
#[must_use]
pub fn build_stored_bitmap(logical_units: &[u32], unit_bytes: u32) -> Option<(u32, u32, Vec<u8>)> {
    if logical_units.is_empty() || unit_bytes == 0 || unit_bytes % 1024 != 0 {
        return None;
    }
    if logical_units.windows(2).any(|pair| pair[0] >= pair[1]) {
        return None;
    }
    let first = logical_units[0];
    let last = *logical_units.last()?;
    let chunk_offset_kb = first.checked_mul(unit_bytes / 1024)?;
    let logical_unit_count = last.checked_sub(first)?.checked_add(1)?;
    let mut bitmap = vec![0_u8; (logical_unit_count as usize).div_ceil(8)];
    for &unit in logical_units {
        let rel = unit - first;
        bitmap[(rel / 8) as usize] |= 1_u8 << (rel % 8);
    }
    Some((chunk_offset_kb, logical_unit_count, bitmap))
}
