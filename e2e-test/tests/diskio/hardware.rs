// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crate::common::hardware::{kv_client, seed_hardware, standard_disk_ids_4, FixtureMedia};
use crowdb_paxos_kv_client::HardwareClient;

#[tokio::test]
#[ignore = "requires the owned dummy DiskIO fixture"]
async fn seed() {
    seed_hardware(
        &HardwareClient::new(kv_client()),
        &standard_disk_ids_4(),
        FixtureMedia::Metadata,
    )
    .await;
}

#[tokio::test]
#[ignore = "requires the owned file-backed DiskIO discovery fixture"]
async fn seed_files() {
    seed_hardware(
        &HardwareClient::new(kv_client()),
        &standard_disk_ids_4(),
        FixtureMedia::File,
    )
    .await;
}
