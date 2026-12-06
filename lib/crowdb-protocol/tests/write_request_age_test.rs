// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The write request age a process waits out. It is one value of the whole
//! process, so this file holds a single test.

use crowdb_protocol::timing::{
    set_write_request_age_ms, write_request_age_ms, InvalidWriteRequestAge, MAX_WRITE_REQUEST_AGE_MS,
};

#[test]
fn a_process_waits_the_ceiling_unless_its_service_names_less() {
    assert_eq!(write_request_age_ms(), MAX_WRITE_REQUEST_AGE_MS);
    for rejected in [0, MAX_WRITE_REQUEST_AGE_MS + 1] {
        assert_eq!(
            set_write_request_age_ms(rejected),
            Err(InvalidWriteRequestAge(rejected))
        );
        assert_eq!(write_request_age_ms(), MAX_WRITE_REQUEST_AGE_MS);
    }
    set_write_request_age_ms(5_000).unwrap();
    assert_eq!(write_request_age_ms(), 5_000);
    set_write_request_age_ms(MAX_WRITE_REQUEST_AGE_MS).unwrap();
    assert_eq!(write_request_age_ms(), MAX_WRITE_REQUEST_AGE_MS);
}
