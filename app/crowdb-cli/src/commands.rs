// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Command module dispatch for cluster operations and attached workloads.
//!
//! Each subcommand module defines a `*Verb` enum (clap) and a `run_*`
//! async function that builds an [`OpContext`] and delegates to the
//! corresponding `ops::*` function.

pub(crate) mod bench;
pub(crate) mod chunk;
pub(crate) mod cluster;
pub(crate) mod paxos_kv;
pub(crate) mod port_alloc;
pub(crate) mod s3;

pub(crate) use bench::{run_bench_verb, BenchVerb};
pub(crate) use chunk::{run_chunk_verb, ChunkVerb};
pub(crate) use cluster::{run_cluster_verb, ClusterVerb};
pub(crate) use paxos_kv::{
    run_group_verb, run_paxos_kv_data_verb, run_replica_verb, run_store_verb, GroupVerb, PaxosKvDataVerb,
    ReplicaVerb, StoreVerb,
};
pub(crate) use port_alloc::{run as run_port_alloc, PortAllocArgs};
pub(crate) use s3::{run_s3_verb, S3Verb};

use std::process::ExitCode;

use crowdb_console_shared::ops::OpContext;

use crate::Cli;

/// Build a Group 0 context from the verified application target.
pub(crate) async fn authority_context(cli: &Cli) -> Result<OpContext, ExitCode> {
    let (management, rpc) = group0_connection(cli).await?;
    Ok(OpContext::new(
        rpc,
        management,
        crowdb_console_shared::ConsoleConfig::default(),
    ))
}

/// An explicit unreachable-member removal may run while an advertised native
/// endpoint is down. Every responding authority must still name the bound UUID.
pub(crate) async fn unreachable_member_context(cli: &Cli) -> Result<OpContext, ExitCode> {
    use crowdb_console_shared::deployment::target::TargetError;
    use crowdb_paxos_kv_client::{ClientConfig, PaxosKvClient};
    use std::sync::Arc;

    let target = cli.target.as_ref().ok_or_else(|| {
        eprintln!("error: select a cluster target before removing a member");
        ExitCode::from(2)
    })?;
    let seeds = &target.identity.group0_management_endpoints;
    let probes = target.identity.group0_rpc_endpoints.iter().map(|endpoint| async {
        let client = Arc::new(PaxosKvClient::new(ClientConfig::new(Vec::new())));
        client.seed_leader(0, 0, endpoint.clone());
        target.verify_native_authority(&client).await.map(|()| client)
    });
    let mut verified = None;
    for result in futures::future::join_all(probes).await {
        match result {
            Ok(client) => {
                verified.get_or_insert(client);
            }
            Err(TargetError::Unavailable) => {}
            Err(error) => {
                eprintln!("error: cluster native identity: {error}");
                return Err(ExitCode::from(2));
            }
        }
    }
    let client = verified.ok_or_else(|| {
        eprintln!("error: no native Group 0 endpoint confirmed the cluster identity");
        ExitCode::from(2)
    })?;
    Ok(OpContext::with_shared_client_preserving_hint(
        client,
        seeds,
        crowdb_console_shared::ConsoleConfig::default(),
    ))
}

pub(crate) async fn group0_connection(cli: &Cli) -> Result<(Vec<String>, String), ExitCode> {
    let target = cli.target.as_ref().ok_or_else(|| {
        eprintln!("error: select --cluster or --management-endpoint before a cluster operation or workload");
        ExitCode::from(2)
    })?;
    target.require_native_transport().await.map_err(|error| {
        eprintln!("error: cluster native transport: {error}");
        ExitCode::from(2)
    })?;
    let native = crowdb_paxos_kv_client::PaxosKvClient::new(crowdb_paxos_kv_client::ClientConfig::new(
        target.identity.group0_management_endpoints.clone(),
    ));
    native.seed_leader(0, 0, target.identity.group0_rpc_endpoints[0].clone());
    target.verify_native_authority(&native).await.map_err(|error| {
        eprintln!("error: cluster native identity: {error}");
        ExitCode::from(2)
    })?;
    Ok((
        target.identity.group0_management_endpoints.clone(),
        target.identity.group0_rpc_endpoints[0].clone(),
    ))
}
