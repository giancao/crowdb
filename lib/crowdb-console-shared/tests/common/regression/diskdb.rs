// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! `DiskDB` of a measurement: the disk groups and disks it places in
//! Group 0, and one instance per KV node.

use super::{
    container, kv,
    options::{tunable, TestSetup},
    service, TestResult,
};
use crowdb_console_shared::{
    config::{NodeEntry, ServerEntry, ServiceType},
    ops::{hardware, OpContext},
};
use crowdb_protocol::{
    common::{DiskId, HwStatus},
    diskdb::rpc::{DiskType, DiskValue},
    key::DiskKey,
    port::namespace::assign_process_ports,
    ServicePort,
};
use std::{fmt::Write as _, path::Path, sync::Arc, time::Duration};

/// The instance that owns the disk groups of `node`.
fn instance(node: &NodeEntry) -> u64 {
    10_000 + node.id
}

async fn nodes(ctx: &OpContext, options: &TestSetup) -> TestResult<Vec<NodeEntry>> {
    if options.disk_groups_per_node == 0 || options.disks_per_group == 0 || options.data_groups.is_empty() {
        return Err("disk groups, disks and data groups must be non-empty".into());
    }
    let mut nodes = ctx.config().nodes.clone();
    nodes.sort_by_key(|node| node.id);
    if nodes.is_empty() {
        return Err("deploy the KV cluster before DiskDB".into());
    }
    ctx.kv().refresh_topology().await?;
    for group in &options.data_groups {
        if ctx.sysmd().get_group(0, *group).await?.is_none() {
            return Err(format!("KV data group 0:{group} does not exist").into());
        }
    }
    Ok(nodes)
}

async fn ensure_hardware(ctx: &OpContext, nodes: &[NodeEntry]) -> TestResult<()> {
    for node in nodes {
        if ctx.sysmd().get_rack(node.rack_id).await?.is_none() {
            let name = ctx
                .config()
                .racks
                .iter()
                .find(|rack| rack.id == node.rack_id)
                .map(|rack| rack.name.clone())
                .unwrap_or_default();
            hardware::add_rack_to_group0(ctx, node.rack_id, &name).await?;
        }
        if ctx.sysmd().get_node(node.rack_id, node.id).await?.is_none() {
            hardware::add_node_to_group0(ctx, node.clone()).await?;
        }
    }
    Ok(())
}

/// Register each node's disk groups and disks, owned by the node's instance
/// and bound to the data groups in turn.
async fn provision(ctx: &OpContext, nodes: &[NodeEntry], options: &TestSetup) -> TestResult<()> {
    let lease_expiry_ms = u64::try_from(std::time::UNIX_EPOCH.elapsed()?.as_millis())? + 3_600_000;
    let hw = crowdb_paxos_kv_client::HardwareClient::from_shared(Arc::clone(ctx.kv_arc()));
    let unit = u64::from(options.disk_unit_size_bytes);
    let zone = options.disk_zone_size_bytes;
    let bytes = options.disk_capacity_bytes;
    if unit == 0 || zone == 0 || bytes == 0 || zone % unit != 0 || bytes % zone != 0 {
        return Err("measurement disks require whole zones and units".into());
    }
    let geometry = DiskValue {
        disk_type: DiskType::BlockSsd as i32,
        status: HwStatus::Up as i32,
        capacity_units: bytes / unit,
        zone_size_units: zone / unit,
        unit_size_bytes: options.disk_unit_size_bytes,
        zone_count: u32::try_from(bytes / zone)?,
        device_path: String::new(),
    };
    let mut bound = 0;
    for node in nodes {
        for local in 1..=u64::try_from(options.disk_groups_per_node)? {
            let group = node.id * 100 + local;
            hardware::add_disk_group_to_group0(ctx, node.id, group, &format!("bench-dg-{group}")).await?;
            for disk in 1..=options.disks_per_group {
                let key = DiskKey {
                    rack_id: node.rack_id,
                    node_id: node.id,
                    disk_group_id: group,
                    disk_id: DiskId {
                        high: group,
                        low: u64::try_from(disk)?,
                    },
                };
                crowdb_paxos_kv_client::test_storage::admit_metadata_disk(&hw, &key, geometry.clone())
                    .await?;
            }
            if ctx
                .sysmd()
                .get_owner(node.rack_id, node.id, group)
                .await?
                .is_none()
            {
                ctx.sysmd()
                    .set_owner(node.rack_id, node.id, group, instance(node), lease_expiry_ms)
                    .await?;
            }
            let data_group = options.data_groups[bound % options.data_groups.len()];
            if let Some(binding) = ctx.sysmd().get_bind(node.rack_id, node.id, group).await? {
                if (binding.store_id, binding.group_id) != (0, data_group) {
                    return Err(format!("disk group {group} is bound to another data group").into());
                }
            } else {
                ctx.sysmd()
                    .set_bind(node.rack_id, node.id, group, 0, data_group)
                    .await?;
            }
            bound += 1;
        }
    }
    Ok(())
}

fn configuration(node: &NodeEntry, http: u16, rpc: u16, seeds: &[String], options: &TestSetup) -> String {
    let mut configuration = format!(
        "[server]\nhttp_listen_addr = \"{host}:{http}\"\nrpc_listen_addr = \"{host}:{rpc}\"\n\
         instance_id = \"{}\"\nkv_server_mgmt_seeds = {seeds:?}\n",
        instance(node),
        host = node.host,
    );
    tunable(&mut configuration, "rpc_workers", options.rpc_workers);
    tunable(&mut configuration, "kv_pool_size", options.kv_connections);
    tunable(
        &mut configuration,
        "kv_rpc_workers",
        options.kv_client_rpc_workers,
    );
    configuration.push_str("\n[metrics]\ninterval_secs = 1\n");
    if options.free_batch || options.free_flush_max_batch.is_some() {
        writeln!(
            configuration,
            "\n[persistence]\nfree_batch_enabled = {}",
            options.free_batch
        )
        .expect("writing to a String cannot fail");
        tunable(
            &mut configuration,
            "free_flush_max_batch",
            options.free_flush_max_batch,
        );
    }
    configuration
}

/// Place the measurement's disks in Group 0 and start one instance per node.
pub async fn start(ctx: &OpContext, workspace: &Path, options: &TestSetup) -> TestResult<()> {
    let nodes = nodes(ctx, options).await?;
    ensure_hardware(ctx, &nodes).await?;
    provision(ctx, &nodes, options).await?;
    let count = u16::try_from(nodes.len())?;
    let http = assign_process_ports(ServicePort::DiskdbHttp, 0, count)?;
    let rpc = assign_process_ports(ServicePort::DiskdbRpc, 0, count)?;
    let seeds = kv::seeds(ctx);
    for (index, node) in nodes.iter().enumerate() {
        let id = format!("diskdb-{}", node.id);
        let directory = service::directory(workspace, node, &id);
        let logs = directory.join("log");
        std::fs::create_dir_all(&logs)?;
        std::fs::create_dir_all(directory.join("conf"))?;
        let config = directory.join("conf/crowdb_diskdb_config.toml");
        std::fs::write(
            &config,
            configuration(node, http[index], rpc[index], &seeds, options),
        )?;
        let launch = service::launch(
            &container::program("crowdb-diskdb"),
            &directory,
            &[Path::new("--config"), &config, Path::new("--log-dir"), &logs],
            Some(format!("http://{}:{}", node.host, http[index])),
        );
        let output = logs.join("crowdb-diskdb.stdout.log");
        let pid = service::run(&launch, &output, Duration::from_secs(30), "DiskDB").await?;
        std::fs::rename(&output, logs.join(format!("crowdb-diskdb-{pid}.out.log")))?;
        let mut server = ServerEntry::new(id, format!("http://{}:{}", node.host, rpc[index]));
        server.rest_port = Some(http[index]);
        server.rpc_port = Some(rpc[index]);
        service::record(ctx, server, ServiceType::Diskdb, node.id, pid, launch)?;
    }
    registered(ctx, nodes.len()).await
}

/// Wait until `expected` instances publish exactly the disk groups the
/// placement authority assigns them.
pub async fn registered(ctx: &OpContext, expected: usize) -> TestResult<()> {
    let registry = crowdb_paxos_kv_client::ServiceRegistryClient::from_shared(Arc::clone(ctx.kv_arc()));
    let hardware = crowdb_paxos_kv_client::HardwareClient::from_shared(Arc::clone(ctx.kv_arc()));
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let instances = registry.read_all_diskdb_instances().await?;
        let groups = hardware.list_disk_groups().await?;
        let owners = hardware.list_owners().await?;
        let publishes = |id: u64, group: u64| {
            instances.iter().any(|(instance, value)| {
                *instance == id
                    && value
                        .extra
                        .as_ref()
                        .and_then(|extra| extra.diskdb.as_ref())
                        .is_some_and(|diskdb| diskdb.owned_dg_ids.contains(&group))
            })
        };
        let loads: Vec<_> = instances
            .iter()
            .map(|(id, _)| owners.iter().filter(|owner| owner.instance_id == *id).count())
            .collect();
        let balanced =
            loads.iter().max().copied().unwrap_or(0) - loads.iter().min().copied().unwrap_or(0) <= 1;
        // A live instance may still be loading groups or dropping an old owner.
        let consistent = instances.iter().all(|(id, value)| {
            value
                .extra
                .as_ref()
                .and_then(|extra| extra.diskdb.as_ref())
                .is_some_and(|diskdb| {
                    diskdb.owned_dg_ids.iter().all(|group| {
                        owners
                            .iter()
                            .any(|owner| owner.dg_id == *group && owner.instance_id == *id)
                    })
                })
        });
        let owned = groups.iter().all(|group| {
            owners.iter().any(|owner| {
                (owner.rack_id, owner.node_id, owner.dg_id) == (group.rack_id, group.node_id, group.dg_id)
                    && publishes(owner.instance_id, group.dg_id)
            })
        });
        if instances.len() >= expected && balanced && consistent && owned {
            return Ok(());
        }
        if std::time::Instant::now() >= deadline {
            return Err(format!(
                "expected {expected} living DiskDB instances with current disk-group ownership before timeout"
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
