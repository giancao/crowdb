// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_console_shared::error::Error;
use crowdb_console_shared::ops::hardware;

fn input() -> hardware::AddDiskInput {
    hardware::AddDiskInput {
        disk_id: "0000000000000000-0000000000000001".into(),
        disk_type: "Ssd".into(),
        capacity_bytes: 8192,
        zone_size_bytes: 4096,
        unit_size_bytes: 4096,
        device_path: "/opt/crowdb/data/disks/test.img".into(),
    }
}

fn rejected_field(input: &hardware::AddDiskInput) -> String {
    match hardware::validate_disk_input(input, 1, 1, 1).unwrap_err() {
        Error::Validation { field, .. } => field,
        other => panic!("not a validation error: {other}"),
    }
}

#[test]
fn capacity_is_whole_units_within_the_zone_count_range() {
    let mut input = input();
    for capacity in [8193, (u64::from(u32::MAX) + 1) * 4096] {
        input.capacity_bytes = capacity;
        assert_eq!(rejected_field(&input), "capacity_bytes");
    }
    input.capacity_bytes = 8192;
    let (entry, _, value) = hardware::validate_disk_input(&input, 1, 1, 1).unwrap();
    assert_eq!(entry.capacity_bytes, 8192);
    assert_eq!(
        (value.capacity_units, value.zone_size_units, value.zone_count),
        (2, 1, 2)
    );
}

#[test]
fn disk_id_sizes_and_type_are_validated() {
    let mut malformed = input();
    malformed.disk_id = "not-a-disk-id".into();
    assert_eq!(rejected_field(&malformed), "disk_id");

    let mut zero_unit = input();
    zero_unit.unit_size_bytes = 0;
    assert_eq!(rejected_field(&zero_unit), "unit_size_bytes");

    let mut ragged_zone = input();
    ragged_zone.zone_size_bytes = 4097;
    assert_eq!(rejected_field(&ragged_zone), "zone_size_bytes");

    let mut small = input();
    small.capacity_bytes = 2048;
    small.unit_size_bytes = 1024;
    assert_eq!(rejected_field(&small), "capacity_bytes");

    let mut unknown = input();
    unknown.disk_type = "Tape".into();
    assert_eq!(rejected_field(&unknown), "disk_type");
}
