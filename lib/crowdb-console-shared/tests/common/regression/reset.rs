// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Reset between measurements: wipe a KV data group and restart the storage services.

use super::{chunkdb, diskdb, process, service, TestResult};
use crowdb_console_shared::{
    clients::http::ServerClient,
    config::ServiceType,
    ops::{cluster, OpContext},
};
use serde::Serialize;
use std::{path::Path, time::Duration};

#[derive(Serialize)]
pub struct TestReset {
    pub new_leader: String,
    pub wiped_nodes: usize,
    pub restarted_services: usize,
}

/// Wipe the user data of `(store, group)` on every confirmed replica and
/// wait for the group to elect a leader again.
pub async fn wipe(ctx: &OpContext, store: u64, group: u64) -> TestResult<TestReset> {
    // Group 0 membership decides which nodes are wiped. The fixture's own
    // server entries may name stopped processes and cannot stand in for it.
    let replicas = ctx.sysmd().list_replicas_in_group(store, group).await?;
    if replicas.is_empty() {
        return Err(format!("group {store}/{group} has no confirmed replicas").into());
    }
    let mut urls = Vec::with_capacity(replicas.len());
    for replica in replicas {
        urls.push(ctx.live_node_mgmt_url(replica.node_id).await?);
    }
    urls.sort();
    urls.dedup();
    let replies = futures::future::join_all(urls.iter().map(|url| async move {
        let accepted = ServerClient::new(url)?
            .wipe_user_data(store, group)
            .await?
            .accepted;
        TestResult::Ok(accepted)
    }))
    .await;
    let wiped = replies.iter().filter(|reply| matches!(reply, Ok(true))).count();
    if wiped != urls.len() {
        return Err(format!("wiped {wiped} of {} KV servers", urls.len()).into());
    }
    let new_leader = cluster::wait_for_leader(&urls, store, group, Duration::from_secs(10))
        .await
        .ok_or_else(|| format!("group {store}/{group} has no leader after the wipe"))?;
    Ok(TestReset {
        new_leader,
        wiped_nodes: wiped,
        restarted_services: 0,
    })
}

async fn registered_since(
    ctx: &OpContext,
    service: &'static str,
    expected: usize,
    since_ms: u64,
) -> TestResult<()> {
    if expected == 0 {
        return Ok(());
    }
    let discovery = ctx.discovery_or_error()?;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        discovery.invalidate(Some(service));
        if discovery.discover_all(service).await.is_ok_and(|instances| {
            instances.len() >= expected
                && instances
                    .iter()
                    .all(|(_, instance)| instance.last_heartbeat_ms >= since_ms)
        }) {
            return Ok(());
        }
        if std::time::Instant::now() >= deadline {
            return Err(format!(
                "expected {expected} fresh {service} registrations after the restart before timeout"
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// `DiskIO` and `DiskDB` are registered again, and `DiskDB` publishes its disk groups.
async fn disks_serving(ctx: &OpContext, diskio: usize, diskdb: usize, since_ms: u64) -> TestResult<()> {
    registered_since(ctx, "diskio", diskio, since_ms).await?;
    registered_since(ctx, "diskdb", diskdb, since_ms).await?;
    if diskdb > 0 {
        diskdb::registered(ctx, diskdb).await?;
    }
    Ok(())
}

/// Stop every storage service and start each again from its retained
/// launch, keeping its identity and endpoints. Returns how many restarted.
pub async fn restart_storage(ctx: &OpContext) -> TestResult<usize> {
    let order = |kind| match kind {
        // DiskDB loads DiskIO ownership while it comes up, and ChunkDB needs both.
        ServiceType::Diskio => Some(0),
        ServiceType::Diskdb => Some(1),
        ServiceType::Chunkdb => Some(2),
        _ => None,
    };
    let mut services = Vec::new();
    {
        let config = ctx.config();
        for server in &config.servers {
            let Some(order) = order(server.service_type) else {
                continue;
            };
            let launch = config
                .local_launches
                .get(&server.id)
                .cloned()
                .ok_or_else(|| format!("{} has no retained launch", server.id))?;
            services.push((order, server.id.clone(), server.pid, launch));
        }
    }
    for (_, _, pid, _) in &services {
        if let Some(pid) = pid {
            process::stop(*pid, Duration::from_secs(15))?;
        }
    }
    let since_ms = u64::try_from(std::time::UNIX_EPOCH.elapsed()?.as_millis())?;
    services.sort_by_key(|(order, ..)| *order);
    let count = |wanted| services.iter().filter(|(order, ..)| *order == wanted).count();
    let (diskio, diskdb, chunkdb) = (count(0), count(1), count(2));
    let mut disks_restarted = false;
    for (order, id, _, launch) in &services {
        if *order == 2 && !disks_restarted {
            disks_serving(ctx, diskio, diskdb, since_ms).await?;
            disks_restarted = true;
        }
        let output = Path::new(&launch.workdir)
            .join("log")
            .join(format!("{id}.restart.stdout.log"));
        let pid = service::run(launch, &output, Duration::from_secs(60), id).await?;
        if let Some(server) = ctx
            .config_mut()
            .servers
            .iter_mut()
            .find(|server| server.id == *id)
        {
            server.pid = Some(pid);
        }
    }
    disks_serving(ctx, diskio, diskdb, since_ms).await?;
    if chunkdb > 0 {
        registered_since(ctx, "chunkdb", chunkdb, since_ms).await?;
        chunkdb::serving(ctx, chunkdb).await?;
    }
    Ok(services.len())
}
