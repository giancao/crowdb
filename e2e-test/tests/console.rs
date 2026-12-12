// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

mod discovery;
mod fixture;
mod group_publication;
mod hardware;
mod logical_publication;

use crate::common::rpc_response_proxy;

#[path = "console/common/bootstrap_authority.rs"]
mod bootstrap_authority;
mod bootstrap_publication;
mod deployment;
mod logical_delete;
mod logical_fanout;
mod observation;
mod replica_cleanup;
mod server_data;
mod server_management;
mod web_catalog;
mod web_hash_slots;
mod web_isolation;
mod web_local_config;

mod web_wal_restart;

mod web_metrics;

mod web_kv;
mod web_node;
mod web_registration;

mod web_management;

mod web_admitted_node;
mod web_disk_group_binding;
mod web_kv_service;
mod web_reconfiguration;
mod web_replicas;
mod web_voters;

mod native_balance;
mod native_binding;
mod native_browser;
mod native_capacity;
mod native_chunks;
pub(crate) mod native_context;
mod native_disk_lifecycle;
mod native_disk_usage;
mod native_load;
mod native_recovery;
mod native_retention;
mod native_s3;
mod native_storage;
mod native_timing;
mod web_leader_removal;

mod native_journal;

mod native_geometry;

mod browser_dataset;
