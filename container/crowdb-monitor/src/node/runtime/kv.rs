// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{durable, service, AcceptedNode, Result};
use crate::{DeploymentProfile, ProcessManager};
use crowdb_protocol::mgmt::node::NodeBinding;
use serde_json::{json, Value};
use std::{collections::BTreeMap, time::Duration};

/// Carries the node's advertised management address from the profile to the
/// generated KV configuration. It is not passed on to the KV process.
const ADVERTISE_ADDRESS: &str = "CROWDB_PAXOS_KV_MANAGEMENT_ADVERTISE_ADDR";

pub(super) fn resume_allowed(profile: &DeploymentProfile, accepted: &AcceptedNode) -> Result<bool> {
    let root = &profile.paths.data_root;
    Ok(accepted.prepared
        && !super::admission::is_cancelled(root, accepted)
        && !root
            .join(format!(
                "retired-bootstrap-{}.json",
                accepted.bootstrap.operation_id
            ))
            .exists()
        && !super::services::kv_paused(profile)?
        && super::recovery::ready(root, accepted)?)
}

pub(super) async fn resume(profile: &DeploymentProfile, processes: &mut ProcessManager) -> Result<()> {
    if let Some(accepted) = durable::read(&profile.paths.data_root.join("accepted-node.json"))? {
        if resume_allowed(profile, &accepted)? {
            ensure_process(profile, processes, &accepted).await?;
        }
    }
    Ok(())
}

pub(super) fn node_profile(config: &super::NodeRuntimeConfig) -> Result<DeploymentProfile> {
    let mut profile = DeploymentProfile::load(&config.profile)?;
    profile.validate_node_catalog()?;
    for service in &mut profile.services {
        service
            .env
            .insert("CROWDB_PHYSICAL_HOST_ID".into(), config.physical_host_id.clone());
    }
    let address = config
        .discovery
        .addresses
        .iter()
        .find(|address| address.is_ipv4() && !address.is_loopback())
        .or_else(|| config.discovery.addresses.first())
        .ok_or("node requires a management advertisement address")?;
    profile
        .services
        .iter_mut()
        .find(|service| service.id == "kv")
        .ok_or("node profile requires KV service")?
        .env
        .insert(ADVERTISE_ADDRESS.into(), address.to_string());
    Ok(profile)
}

pub(super) fn ports_from_root(root: &std::path::Path) -> Result<(u16, u16)> {
    let policy = crate::node::read_node_policy(root)?.ok_or("accepted node policy is absent")?;
    policy.setup.paxos_kv_ports().ok_or_else(|| {
        "accepted node policy has no enabled Paxos KV listeners"
            .to_owned()
            .into()
    })
}

pub(super) fn ports(profile: &DeploymentProfile) -> Result<(u16, u16)> {
    ports_from_root(&profile.paths.data_root)
}

pub(super) async fn bind(
    profile: &DeploymentProfile,
    processes: &mut ProcessManager,
    binding: NodeBinding,
) -> Result<Value> {
    let root = &profile.paths.data_root;
    if root
        .join(format!(
            "retired-bootstrap-{}.json",
            uuid::Uuid::parse_str(&binding.bootstrap.operation_id)?
        ))
        .exists()
    {
        return Err("bootstrap operation is retired".into());
    }
    let accepted: AcceptedNode =
        durable::read(&root.join("accepted-node.json"))?.ok_or("node not prepared")?;
    if !accepted.prepared
        || accepted.node_id != binding.node_id
        || accepted.bootstrap != binding.bootstrap
        || super::admission::is_cancelled(root, &accepted)
    {
        return Err("binding differs from accepted bootstrap".into());
    }
    super::verify_binding(&binding).await?;
    let first_binding = !root.join("node-binding.json").exists();
    durable::write(&root.join("node-binding.json"), &binding)?;
    if first_binding
        && !root
            .join(format!("kv/node-{}/conf/system-bootstrap.json", accepted.node_id))
            .exists()
    {
        processes.stop("kv", Duration::from_secs(10)).await?;
        start_kv(profile, processes, &accepted).await?;
    }
    Ok(json!({}))
}

pub(super) async fn start_kv(
    profile: &DeploymentProfile,
    processes: &mut ProcessManager,
    accepted: &AcceptedNode,
) -> Result<()> {
    ensure_process(profile, processes, accepted).await?;
    wait_ready(profile, processes).await
}

async fn wait_ready(profile: &DeploymentProfile, processes: &mut ProcessManager) -> Result<()> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(1))
        .build()?;
    let (management_port, _) = ports(profile)?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if client
            .get(format!("http://127.0.0.1:{management_port}/health"))
            .send()
            .await
            .is_ok_and(|reply| reply.status().is_success())
        {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline || !processes.alive("kv")? {
            return Err("KV server did not become ready".into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

// Retained replicas need authenticated discovery before they can form a quorum.
// Starting their process must not make discovery wait for that quorum.
pub(super) async fn ensure_process(
    profile: &DeploymentProfile,
    processes: &mut ProcessManager,
    accepted: &AcceptedNode,
) -> Result<()> {
    super::recovery::check(&profile.paths.data_root, accepted)?;
    spawn(profile, processes, accepted).await
}

// Explicit cleanup already validates the accepted bootstrap and seals retirement.
// Its local deletion endpoint must remain available after recovery is fenced.
pub(super) async fn start_for_cleanup(
    profile: &DeploymentProfile,
    processes: &mut ProcessManager,
    accepted: &AcceptedNode,
) -> Result<()> {
    spawn(profile, processes, accepted).await?;
    wait_ready(profile, processes).await
}

/// The keys of a KV server this node decides: identity, listeners, paths
/// and the Group 0 seeds. The node's `kv` override supplies any tunable.
fn configuration(
    profile: &DeploymentProfile,
    accepted: &AcceptedNode,
    root: &std::path::Path,
    advertise: Option<String>,
    seeds: Vec<String>,
) -> Result<String> {
    let (management_port, rpc_port) = ports(profile)?;
    let rpc_health_port = rpc_port
        .checked_add(1)
        .ok_or("Paxos KV RPC listener has no health port")?;
    let node_id = i64::try_from(accepted.node_id)?;
    let mut node = toml::Table::new();
    node.insert("node_id".into(), node_id.into());
    node.insert("instance_id".into(), node_id.into());
    node.insert("root".into(), root.to_string_lossy().into_owned().into());
    node.insert(
        "recovery_root".into(),
        profile.paths.data_root.to_string_lossy().into_owned().into(),
    );
    node.insert("management_port".into(), i64::from(management_port).into());
    if let Some(address) = advertise {
        node.insert("management_advertise_addr".into(), address.into());
    }
    node.insert(
        "rpc_ports".into(),
        toml::Value::Array(vec![
            i64::from(rpc_port).into(),
            i64::from(rpc_health_port).into(),
        ]),
    );
    node.insert(
        "group0_management_seeds".into(),
        toml::Value::Array(seeds.into_iter().map(Into::into).collect()),
    );
    let mut generated = toml::Table::new();
    generated.insert("node".into(), toml::Value::Table(node));
    Ok(toml::to_string(&generated)?)
}

async fn spawn(
    profile: &DeploymentProfile,
    processes: &mut ProcessManager,
    accepted: &AcceptedNode,
) -> Result<()> {
    if processes.owns("kv") && processes.alive("kv")? {
        return Ok(());
    }
    if processes.owns("kv") {
        processes.stop("kv", Duration::from_secs(5)).await?;
    }
    let mut kv = service(profile, "kv")?;
    let advertise = kv.env.remove(ADVERTISE_ADDRESS);
    kv.env.insert(
        "CROWDB_PAXOS_KV_CLUSTER_ID".into(),
        accepted.bootstrap.cluster_id.clone(),
    );
    let root = profile
        .paths
        .data_root
        .join("kv")
        .join(format!("node-{}", accepted.node_id));
    std::fs::create_dir_all(&root)?;
    let seeds = durable::read::<NodeBinding>(&profile.paths.data_root.join("node-binding.json"))?
        .map(|binding| binding.management_seeds)
        .unwrap_or_default();
    let generated = configuration(profile, accepted, &root, advertise, seeds)?;
    let composed = super::services::compose_generated(profile, "kv", &generated)?;
    // Written again at every start. `<data_root>/services` holds the managed
    // services of the node's intents, which KV is not launched from.
    std::fs::create_dir_all(&profile.paths.run_root)?;
    let config = profile.paths.run_root.join("kv.toml");
    durable::write_bytes(&config, composed.as_bytes())?;
    kv.args = vec![
        "--config".into(),
        config.to_string_lossy().into_owned(),
        "--log-dir".into(),
        profile.paths.log_root.join("kv").to_string_lossy().into_owned(),
        "--log".into(),
    ];
    processes.start(&kv, &BTreeMap::new()).await?;
    Ok(())
}
pub(super) async fn ensure_start_allowed(profile: &crate::DeploymentProfile) -> super::Result<()> {
    use crowdb_protocol::mgmt::node::NodeServiceAction;
    if profile.paths.data_root.join("node-binding.json").exists()
        && super::services::desired(profile).await?.iter().any(|intent| {
            intent.kind == "kv"
                && matches!(intent.action, NodeServiceAction::Stop | NodeServiceAction::Delete)
        })
    {
        return Err("KV is stopped by the current cluster intent".into());
    }
    Ok(())
}
