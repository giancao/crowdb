// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::TestResult;
use clap::Parser;
use std::fmt::Write as _;

/// What one measurement deploys. A tunable it leaves unset keeps the service's default.
#[derive(Clone, Debug, Parser)]
#[allow(clippy::struct_excessive_bools)] // Independent command-line switches for separate services.
pub struct TestSetup {
    #[arg(long, value_parser = ["kv", "diskdb", "chunkdb", "combined"])]
    pub kind: String,
    #[arg(long, default_value_t = 3)]
    pub nodes: usize,
    #[arg(long)]
    pub rpc_workers: Option<u64>,
    #[arg(long)]
    pub peer_pool_size: Option<u64>,
    #[arg(long)]
    pub max_inflight: Option<u64>,
    #[arg(long)]
    pub coalesce_max_keys: Option<u64>,
    #[arg(long)]
    pub event_write: bool,
    #[arg(long)]
    pub send_queue_capacity: Option<u64>,
    #[arg(long)]
    pub metrics_interval: Option<u64>,
    #[arg(long)]
    pub kv_backend: Option<String>,
    #[arg(long)]
    pub wal_backend: Option<String>,
    #[arg(long)]
    pub no_fsync: bool,
    #[arg(long, default_value_t = 1)]
    pub disk_groups_per_node: usize,
    #[arg(long, default_value_t = 4)]
    pub disks_per_group: usize,
    #[arg(long, default_value_t = 1_099_511_627_776)]
    pub disk_capacity_bytes: u64,
    #[arg(long, default_value_t = 274_877_906_944)]
    pub disk_zone_size_bytes: u64,
    #[arg(long, default_value_t = 1_048_576)]
    pub disk_unit_size_bytes: u32,
    #[arg(long, value_delimiter = ',', default_value = "1")]
    pub data_groups: Vec<u64>,
    #[arg(long)]
    pub kv_connections: Option<u64>,
    #[arg(long)]
    pub kv_client_rpc_workers: Option<u64>,
    #[arg(long)]
    pub free_batch: bool,
    #[arg(long)]
    pub free_flush_max_batch: Option<u64>,
    #[arg(long, default_value_t = 3)]
    pub chunkdb_instances: usize,
    #[arg(long)]
    pub diskdb_connections: Option<u64>,
    #[arg(long)]
    pub diskdb_client_rpc_workers: Option<u64>,
    #[arg(long)]
    pub diskio_rpc_workers: Option<u64>,
    #[arg(long, default_value = "null", value_parser = ["null", "mem"])]
    pub diskio_dummy_disk_type: String,
}

/// Append `key = value` to a configuration the fixture writes, when the measurement sets it.
pub fn tunable(configuration: &mut String, key: &str, value: Option<impl std::fmt::Display>) {
    if let Some(value) = value {
        writeln!(configuration, "{key} = {value}").expect("writing to a String cannot fail");
    }
}

/// A configuration the product generates, with each `(section, key, value)`
/// the measurement sets written into it.
pub fn with_tunables(generated: &str, values: &[(&str, &str, Option<u64>)]) -> TestResult<String> {
    let mut configuration: toml::Table = toml::from_str(generated)?;
    for (section, key, value) in values {
        let Some(value) = value else { continue };
        configuration
            .entry(*section)
            .or_insert_with(|| toml::Value::Table(toml::Table::new()))
            .as_table_mut()
            .ok_or_else(|| format!("[{section}] of the generated configuration is not a table"))?
            .insert((*key).into(), toml::Value::Integer(i64::try_from(*value)?));
    }
    Ok(toml::to_string(&configuration)?)
}
