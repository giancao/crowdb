// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! `ChunkDB` of a measurement: the chunk hash slot layout it initializes in
//! Group 0, and its instances on distinct nodes.

use super::{
    container, kv,
    options::{with_tunables, TestSetup},
    service, TestResult,
};
use crowdb_console_shared::{
    config::{NodeEntry, ServerEntry, ServiceType},
    lifecycle::{chunkdb_config, ChunkdbDeployRequest},
    ops::OpContext,
};
use crowdb_paxos_kv_client::RangeBindingClient;
use crowdb_protocol::{
    chunk_slot::{ChunkSlotBootstrap, ChunkStorageGroup},
    port::namespace::assign_process_ports,
    ServicePort,
};
use std::{collections::HashSet, path::Path, sync::Arc, time::Duration};

/// The data groups that store chunk state.
const STORAGE_GROUPS: [u64; 3] = [1, 2, 3];

fn instance(index: usize) -> TestResult<u64> {
    Ok(20_000 + u64::try_from(index)?)
}

/// Divide the chunk hash slots among the instances and the storage groups.
async fn initialize_layout(ctx: &OpContext, instances: usize) -> TestResult<()> {
    for group in STORAGE_GROUPS {
        kv::ensure_data_group(ctx, group).await?;
    }
    let bootstrap = ChunkSlotBootstrap {
        service_instances: (0..instances).map(instance).collect::<TestResult<_>>()?,
        storage_groups: STORAGE_GROUPS
            .map(|group_id| ChunkStorageGroup {
                store_id: 0,
                group_id,
            })
            .into(),
    };
    let maps = crowdb_paxos_kv_client::ChunkSlotMapClient::new(Arc::clone(ctx.kv_arc()));
    Ok(maps.initialize_dynamic_layout(&bootstrap).await?)
}

fn configuration(
    node: &NodeEntry,
    instance: u64,
    http: u16,
    rpc: u16,
    seeds: &[String],
    options: &TestSetup,
) -> TestResult<String> {
    let generated = chunkdb_config(
        &ChunkdbDeployRequest {
            local_deployment: false,
            instance_id: instance,
            http_port: http,
            rpc_port: rpc,
            kv_server_mgmt_seeds: seeds.to_vec(),
        },
        node,
    );
    with_tunables(
        &generated,
        &[
            ("server", "rpc_workers", options.rpc_workers),
            ("server", "kv_pool_size", options.kv_connections),
            ("server", "kv_rpc_workers", options.kv_client_rpc_workers),
            ("server", "diskdb_pool_size", options.diskdb_connections),
            ("server", "diskdb_rpc_workers", options.diskdb_client_rpc_workers),
        ],
    )
}

/// Start instance `index` on `node` and return its host PID and what the fixture retains of it.
async fn launch(
    index: usize,
    node: &NodeEntry,
    ports: (u16, u16),
    workspace: &Path,
    seeds: &[String],
    options: &TestSetup,
) -> TestResult<(ServerEntry, u32, crowdb_console_shared::config::LocalLaunchSpec)> {
    let (http, rpc) = ports;
    let id = format!("chunkdb-{}", index + 1);
    let directory = service::directory(workspace, node, &id);
    let logs = directory.join("log");
    std::fs::create_dir_all(&logs)?;
    std::fs::create_dir_all(directory.join("conf"))?;
    let config = directory.join("conf/crowdb_chunkdb_config.toml");
    std::fs::write(
        &config,
        configuration(node, instance(index)?, http, rpc, seeds, options)?,
    )?;
    let mut launch = service::launch(
        &container::program("crowdb-chunkdb"),
        &directory,
        &[Path::new("--config"), &config, Path::new("--log-dir"), &logs],
        Some(format!("http://{}:{http}", node.host)),
    );
    if let Some(interval) = options.metrics_interval {
        launch
            .args
            .extend(["--metrics-interval".into(), interval.to_string()]);
    }
    let output = logs.join("crowdb-chunkdb.stdout.log");
    let pid = service::run(&launch, &output, Duration::from_secs(30), "ChunkDB").await?;
    let mut server = ServerEntry::new(id, format!("http://{}:{rpc}", node.host));
    server.rest_port = Some(http);
    server.rpc_port = Some(rpc);
    Ok((server, pid, launch))
}

/// Initialize the chunk hash slot layout and start the instances on distinct nodes.
pub async fn start(ctx: &OpContext, workspace: &Path, options: &TestSetup) -> TestResult<()> {
    let instances = options.chunkdb_instances;
    let mut nodes = ctx.config().nodes.clone();
    nodes.sort_by_key(|node| node.id);
    if instances == 0 || nodes.len() < instances {
        return Err(format!("ChunkDB needs at least {instances} configured nodes").into());
    }
    let seeds = kv::seeds(ctx);
    if seeds.is_empty() {
        return Err("deploy KV before ChunkDB".into());
    }
    initialize_layout(ctx, instances).await?;
    let count = u16::try_from(instances)?;
    let http = assign_process_ports(ServicePort::ChunkdbHttp, 0, count)?;
    let rpc = assign_process_ports(ServicePort::ChunkdbRpc, 0, count)?;
    let started =
        futures::future::join_all(
            nodes.iter().take(instances).enumerate().map(|(index, node)| {
                launch(index, node, (http[index], rpc[index]), workspace, &seeds, options)
            }),
        )
        .await;
    for (node, started) in nodes.iter().zip(started) {
        let (server, pid, launch) = started?;
        service::record(ctx, server, ServiceType::Chunkdb, node.id, pid, launch)?;
    }
    serving(ctx, instances).await
}

/// Wait until `instances` are registered, own hash slots and have loaded
/// that ownership.
pub async fn serving(ctx: &OpContext, instances: usize) -> TestResult<()> {
    registered(ctx, instances).await?;
    bound(ctx, instances).await?;
    loaded(ctx, instances).await
}

async fn registered(ctx: &OpContext, instances: usize) -> TestResult<()> {
    let discovery = ctx.discovery_or_error()?;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        discovery.invalidate(Some("chunkdb"));
        if discovery
            .discover_all("chunkdb")
            .await
            .is_ok_and(|registered| registered.len() >= instances)
        {
            return Ok(());
        }
        if std::time::Instant::now() >= deadline {
            return Err(format!("expected {instances} living ChunkDB instances before timeout").into());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn bound(ctx: &OpContext, instances: usize) -> TestResult<()> {
    let bindings = RangeBindingClient::from_shared(Arc::clone(ctx.kv_arc()));
    let deadline = std::time::Instant::now() + Duration::from_secs(35);
    loop {
        if bindings.refresh().await.is_ok() {
            let owners: HashSet<_> = bindings
                .snapshot()
                .iter()
                .map(|binding| binding.instance_id)
                .collect();
            if owners.len() == instances {
                return Ok(());
            }
        }
        if std::time::Instant::now() >= deadline {
            return Err("complete ChunkDB hash slot ownership was not published before timeout".into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn loaded(ctx: &OpContext, instances: usize) -> TestResult<()> {
    let urls: Vec<_> = {
        let config = ctx.config();
        config
            .servers
            .iter()
            .filter(|server| server.service_type == ServiceType::Chunkdb)
            .filter_map(|server| {
                let host = &config.node(server.node_id?)?.host;
                Some(format!("http://{host}:{}/ready", server.rest_port?))
            })
            .collect()
    };
    if urls.len() < instances {
        return Err(format!(
            "expected {instances} ChunkDB readiness URLs, found {}",
            urls.len()
        )
        .into());
    }
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()?;
    let deadline = std::time::Instant::now() + Duration::from_secs(35);
    loop {
        let responses = futures::future::join_all(urls.iter().map(|url| client.get(url).send())).await;
        if responses.iter().all(|response| {
            response
                .as_ref()
                .is_ok_and(|response| response.status().is_success())
        }) {
            return Ok(());
        }
        if std::time::Instant::now() >= deadline {
            return Err(
                "published hash slot ownership was not loaded by every ChunkDB instance before timeout"
                    .into(),
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
