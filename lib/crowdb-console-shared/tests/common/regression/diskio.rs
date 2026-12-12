// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! `DiskIO` of a measurement: one dummy-disk instance per node, serving the
//! node's first disk group.

use super::{
    container, kv,
    options::{with_tunables, TestSetup},
    service, TestResult,
};
use crowdb_console_shared::{
    config::{NodeEntry, ServerEntry, ServiceType},
    lifecycle::{diskio_config, DiskioDeployRequest},
    ops::{cluster, OpContext},
};
use crowdb_protocol::{port::namespace::assign_process_ports, ServicePort};
use std::{collections::HashMap, path::Path, time::Duration};

async fn configuration(
    ctx: &OpContext,
    node: &NodeEntry,
    rpc: u16,
    seed: &str,
    options: &TestSetup,
) -> TestResult<String> {
    let generated = diskio_config(
        &DiskioDeployRequest {
            instance_id: 30_000 + node.id,
            rpc_port: rpc,
            rack_id: node.rack_id,
            node_id: node.id,
            disk_group_id: node.id * 100 + 1,
            kv_server_mgmt_seeds: vec![seed.to_owned()],
            dummy_disk_type: options.diskio_dummy_disk_type.clone(),
            o_direct: true,
        },
        node,
    );
    let configured = with_tunables(
        &generated,
        &[
            ("server", "rpc_workers", options.diskio_rpc_workers),
            ("metrics", "interval_secs", options.metrics_interval),
        ],
    )?;
    let mut profile: toml::Table = toml::from_str(&configured)?;
    profile
        .get_mut("group0")
        .and_then(toml::Value::as_table_mut)
        .ok_or("generated DiskIO configuration lacks group0")?
        .insert("auto_discover_disks".into(), false.into());
    let mut disks = Vec::new();
    for (id, geometry) in ctx
        .sysmd()
        .list_disks_in_group(node.rack_id, node.id, node.id * 100 + 1)
        .await?
    {
        let capacity = geometry
            .zone_size_units
            .checked_mul(u64::from(geometry.unit_size_bytes))
            .ok_or("zone capacity overflow")?;
        let mut disk = toml::Table::new();
        disk.insert("id".into(), format!("{:x}:{:x}", id.high, id.low).into());
        disk.insert("path".into(), "".into());
        disk.insert(
            "zone_capacities".into(),
            toml::Value::Array(vec![
                i64::try_from(capacity)?.into();
                usize::try_from(geometry.zone_count)?
            ]),
        );
        disks.push(toml::Value::Table(disk));
    }
    if disks.is_empty() {
        return Err("DiskIO measurement requires admitted disks".into());
    }
    profile.insert("disk".into(), disks.into());
    Ok(toml::to_string(&profile)?)
}

/// Start one instance per node and wait until Group 0 lists each with the
/// disk group it owns.
pub async fn start(ctx: &OpContext, workspace: &Path, options: &TestSetup) -> TestResult<()> {
    let mut nodes = ctx.config().nodes.clone();
    nodes.sort_by_key(|node| node.id);
    let seed = cluster::wait_for_leader(&kv::seeds(ctx), 0, 0, Duration::from_secs(10))
        .await
        .ok_or("Group 0 has no leader before DiskIO deployment")?;
    let ports = assign_process_ports(ServicePort::DiskioRpc, 0, u16::try_from(nodes.len())?)?;
    let mut owners = HashMap::with_capacity(nodes.len());
    for (node, rpc) in nodes.iter().zip(ports) {
        let id = format!("diskio-{}", node.id);
        let directory = service::directory(workspace, node, &id);
        let logs = directory.join("log");
        std::fs::create_dir_all(&logs)?;
        std::fs::create_dir_all(directory.join("conf"))?;
        let config = directory.join("conf/crowdb_diskio_config.toml");
        std::fs::write(&config, configuration(ctx, node, rpc, &seed, options).await?)?;
        // Readiness is the registration below: it proves the synchronization
        // with KV and the published ownership.
        let launch = service::launch(
            &container::program("crowdb-diskio"),
            &directory,
            &[Path::new("--config"), &config, Path::new("--log-dir"), &logs],
            None,
        );
        let output = logs.join("crowdb-diskio.stdout.log");
        let pid = service::run(&launch, &output, Duration::ZERO, "DiskIO").await?;
        let endpoint = format!("http://{}:{rpc}", node.host);
        owners.insert(
            30_000 + node.id,
            (format!("{}:{rpc}", node.host), node.id * 100 + 1),
        );
        let mut server = ServerEntry::new(id, endpoint);
        server.rpc_port = Some(rpc);
        service::record(ctx, server, ServiceType::Diskio, node.id, pid, launch)?;
    }
    registered(ctx, &owners).await
}

/// `owners` maps an instance to its RPC endpoint and the disk group it owns.
async fn registered(ctx: &OpContext, owners: &HashMap<u64, (String, u64)>) -> TestResult<()> {
    let discovery = ctx.discovery_or_error()?;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        discovery.invalidate(Some("diskio"));
        if discovery.discover_all("diskio").await.is_ok_and(|instances| {
            instances.len() == owners.len()
                && instances.into_iter().all(|(_, instance)| {
                    owners
                        .get(&instance.instance_id)
                        .is_some_and(|(endpoint, group)| {
                            instance.rpc_endpoint == *endpoint
                                && instance
                                    .extra
                                    .and_then(|extra| extra.diskdb)
                                    .is_some_and(|diskio| diskio.owned_dg_ids == [*group])
                        })
                })
        }) {
            return Ok(());
        }
        if std::time::Instant::now() >= deadline {
            return Err(format!(
                "expected {} exact living DiskIO ownership registrations before timeout",
                owners.len()
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}
