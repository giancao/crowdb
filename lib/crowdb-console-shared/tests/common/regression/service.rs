// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Start of one storage service and what the fixture retains of it.

use super::{container::TestContainer, TestResult};
use crowdb_console_shared::{
    config::{LocalLaunchSpec, NodeEntry, ServerEntry, ServiceType},
    ops::OpContext,
};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};

/// The directory of service `id` on `node`, below the fixture's `workspace`.
pub fn directory(workspace: &Path, node: &NodeEntry, id: &str) -> PathBuf {
    workspace
        .join(format!("rack{}", node.rack_id))
        .join(format!("node{}", node.id))
        .join(id)
}

/// How to start a storage service again: its program in the node image, its
/// arguments and its directory.
pub fn launch(
    program: &Path,
    directory: &Path,
    arguments: &[&Path],
    readiness: Option<String>,
) -> LocalLaunchSpec {
    LocalLaunchSpec {
        program: program.to_string_lossy().into_owned(),
        args: arguments
            .iter()
            .map(|argument| argument.to_string_lossy().into_owned())
            .collect(),
        workdir: directory.to_string_lossy().into_owned(),
        readiness_url: readiness,
        ..Default::default()
    }
}

/// Start the program of `launch`, appending what it prints to `output`, and
/// return its host PID once it is ready: its readiness URL answers, or
/// without one it still runs after 200 ms.
pub async fn run(
    launch: &LocalLaunchSpec,
    output: &Path,
    timeout: Duration,
    service: &str,
) -> TestResult<u32> {
    let mut container = TestContainer::start(
        Path::new(&launch.program),
        Path::new(&launch.workdir),
        &launch.args,
        output,
    )
    .await?;
    if let Some(url) = &launch.readiness_url {
        container.ready(url, output, timeout, service).await?;
    } else {
        tokio::time::sleep(Duration::from_millis(200)).await;
        container.running(service, output)?;
    }
    Ok(container.detach())
}

/// Retain a started service: its entry for the measurement client and the
/// launch a later restart repeats.
pub fn record(
    ctx: &OpContext,
    mut server: ServerEntry,
    kind: ServiceType,
    node: u64,
    pid: u32,
    launch: LocalLaunchSpec,
) -> TestResult<()> {
    server.service_type = kind;
    server.node_id = Some(node);
    server.rpc_url = Some(server.url.clone());
    server.auto_start = true;
    server.pid = Some(pid);
    let mut config = ctx.config_mut();
    config.local_launches.insert(server.id.clone(), launch);
    Ok(config.add_server(server)?)
}
