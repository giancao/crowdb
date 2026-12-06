// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_common::ec_isal::{crc32c_combine, crc32c_update};

#[test]
fn combining_two_checksums_equals_the_checksum_of_the_concatenation() {
    let bytes: Vec<u8> = (0..200_000_u32)
        .map(|index| index.wrapping_mul(2_654_435_761).to_le_bytes()[3])
        .collect();
    for split in [0, 1, 17, 29, 4096, 65_487, 199_999, 200_000] {
        let (first, second) = bytes.split_at(split);
        let combined = crc32c_combine(
            crc32c_update(0, first),
            crc32c_update(0, second),
            second.len() as u64,
        );
        assert_eq!(combined, crc32c_update(0, &bytes), "split {split}");
    }
}
