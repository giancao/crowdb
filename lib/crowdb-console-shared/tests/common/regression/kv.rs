// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The KV servers of a measurement: one container per voter on `127.0.0.1`.

use super::{
    container::{self, TestContainer},
    options::{tunable, TestSetup},
    TestResult,
};
use crowdb_console_shared::{
    config::{NodeEntry, RackEntry, ServerEntry, ServiceType},
    ops::{kv_logical, OpContext},
};
use crowdb_protocol::{port::namespace::assign_process_ports, ServicePort};
use std::{path::Path, time::Duration};

const RACK: u64 = 1;

/// The election preset, proposal window and transport settings of a KV
/// server are keys of its configuration file.
fn configuration(options: &TestSetup) -> String {
    let mut configuration = String::from("election_profile = \"e2e\"\n[paxos]\n");
    tunable(&mut configuration, "max_inflight_proposals", options.max_inflight);
    tunable(&mut configuration, "coalesce_max_keys", options.coalesce_max_keys);
    configuration.push_str("[server]\n");
    tunable(&mut configuration, "rpc_workers", options.rpc_workers);
    tunable(&mut configuration, "peer_pool_size", options.peer_pool_size);
    tunable(
        &mut configuration,
        "event_write",
        options.event_write.then_some(true),
    );
    tunable(
        &mut configuration,
        "send_queue_capacity",
        options.send_queue_capacity,
    );
    if let Some(interval) = options.metrics_interval {
        configuration.push_str("[metrics]\n");
        tunable(&mut configuration, "interval_secs", Some(interval));
    }
    configuration
}

/// The storage backends have no key in the configuration file.
fn backend_arguments(options: &TestSetup) -> Vec<String> {
    let mut arguments = Vec::new();
    if let Some(backend) = &options.kv_backend {
        arguments.extend(["--kv-backend".into(), backend.clone()]);
    }
    if let Some(backend) = &options.wal_backend {
        arguments.extend(["--wal-backend".into(), backend.clone()]);
    }
    if options.no_fsync {
        arguments.push("--no-fsync".into());
    }
    arguments
}

/// Start one KV server whose root is `directory` and return its host PID.
async fn launch(
    node: u64,
    management: u16,
    rpc: u16,
    directory: &Path,
    options: &TestSetup,
) -> TestResult<u32> {
    let logs = directory.join("log");
    std::fs::create_dir_all(&logs)?;
    let config = directory.join("kv.toml");
    std::fs::write(&config, configuration(options))?;
    let mut arguments: Vec<String> = [
        "--management-addr",
        "127.0.0.1",
        "--management-port",
        &management.to_string(),
        "--ports",
        &rpc.to_string(),
        "--node-id",
        &node.to_string(),
    ]
    .map(String::from)
    .into();
    arguments.extend(backend_arguments(options));
    for (name, path) in [("--root", directory), ("--log-dir", &logs), ("--config", &config)] {
        arguments.extend([name.into(), path.to_string_lossy().into_owned()]);
    }
    let output = logs.join("crowdb-paxos-kv-server.stdout.log");
    let mut container = TestContainer::start(
        &container::program("crowdb-paxos-kv-server"),
        directory,
        &arguments,
        &output,
    )
    .await?;
    let printed = logs.join(format!("crowdb-paxos-kv-server-{}.out.log", container.pid));
    std::fs::rename(&output, &printed)?;
    container
        .ready(
            &format!("http://127.0.0.1:{management}"),
            &printed,
            Duration::from_secs(30),
            "KV server",
        )
        .await?;
    Ok(container.detach())
}

/// Start `options.nodes` KV servers below `workspace` and retain their
/// bootstrap inputs in the context's configuration, without writing Group 0.
pub async fn start(ctx: &OpContext, workspace: &Path, options: &TestSetup) -> TestResult<Vec<u64>> {
    let count = u16::try_from(options.nodes)?;
    let nodes: Vec<u64> = (1..=u64::from(count)).collect();
    ctx.config_mut().add_rack(RackEntry {
        id: RACK,
        name: format!("rack-{RACK}"),
    })?;
    let management = assign_process_ports(ServicePort::PaxosKvServerMgmt, 0, count)?;
    let rpc = assign_process_ports(ServicePort::PaxosKvServerRpc, 0, count)?;
    for (index, &node) in nodes.iter().enumerate() {
        ctx.config_mut().add_node(NodeEntry {
            id: node,
            rack_id: RACK,
            host: "127.0.0.1".into(),
            ssh_port: 22,
            ssh_user: String::new(),
            ssh_key: None,
            ssh_password: None,
            ssh_credential_ref: None,
        })?;
        // WAL and tree data are direct children of the server's own directory.
        let directory = workspace
            .join(format!("rack{RACK}"))
            .join(format!("node{node}"))
            .join(format!("kv-server-{node}"));
        let pid = launch(node, management[index], rpc[index], &directory, options).await?;
        let mut server = ServerEntry::new(
            node.to_string(),
            format!("http://127.0.0.1:{}", management[index]),
        );
        server.node_id = Some(node);
        server.rpc_url = Some(format!("http://127.0.0.1:{}", rpc[index]));
        server.rest_port = Some(management[index]);
        server.rpc_port = Some(rpc[index]);
        server.auto_start = true;
        server.pid = Some(pid);
        ctx.config_mut().add_server(server)?;
    }
    // Sysdata writes of the bootstrap go to the first server until a leader is known.
    ctx.seed_group0_leader(format!("127.0.0.1:{}", rpc[0]));
    Ok(nodes)
}

/// The management URLs of the fixture's KV servers.
pub fn seeds(ctx: &OpContext) -> Vec<String> {
    ctx.config()
        .servers
        .iter()
        .filter(|server| server.service_type == ServiceType::PaxosKv)
        .map(|server| server.url.clone())
        .collect()
}

/// Create data group `group` on the three voters, or confirm it has the fixture's replicas.
pub async fn ensure_data_group(ctx: &OpContext, group: u64) -> TestResult<()> {
    let existing = ctx.sysmd().get_group(0, group).await?;
    let replicas = ctx.sysmd().list_replicas_in_group(0, group).await?;
    if existing.is_none() && replicas.is_empty() {
        return Ok(kv_logical::add_group(ctx, 0, group, 100 + group, &[1, 2, 3]).await?);
    }
    let mut actual: Vec<_> = replicas
        .iter()
        .map(|replica| (replica.replica_id, replica.node_id))
        .collect();
    actual.sort_unstable();
    if existing.is_some() && actual == [(100 + group, 1), (101 + group, 2), (102 + group, 3)] {
        Ok(())
    } else {
        Err(format!("data group 0/{group} exists with other replicas").into())
    }
}
