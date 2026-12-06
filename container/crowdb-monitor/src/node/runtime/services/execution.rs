// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{bounded_error, durable, service, Execution, Result};
use crate::{DeploymentProfile, ProcessManager};
use crowdb_protocol::mgmt::node::{NodeBinding, NodeServiceAction, NodeServiceIntent};
use serde_json::{json, Value};
use std::time::Duration;

/// How long a launched service has to pass its first readiness probe while a
/// command waits for it.
const STARTUP_WINDOW: Duration = Duration::from_secs(10);

pub(in crate::node::runtime) async fn stop_unhealthy(
    profile: &DeploymentProfile,
    processes: &mut ProcessManager,
    intent: &NodeServiceIntent,
) -> Result<()> {
    let binding: NodeBinding =
        durable::read(&profile.paths.data_root.join("node-binding.json"))?.ok_or("node is unbound")?;
    if binding.node_id != intent.node_id || binding.bootstrap.cluster_id != intent.cluster_id {
        return Err("service intent belongs to another node or cluster".into());
    }
    tokio::time::timeout(Duration::from_secs(3), super::super::verify_binding(&binding)).await??;
    verify_intent(&binding, intent).await?;
    let id = if intent.kind == "kv" {
        "kv"
    } else {
        &intent.service_id
    };
    processes.stop(id, Duration::from_secs(10)).await?;
    Ok(())
}

pub(in crate::node::runtime) async fn execute(
    profile: &DeploymentProfile,
    processes: &mut ProcessManager,
    intent: NodeServiceIntent,
) -> Result<Value> {
    execute_with_readiness(profile, processes, intent, true).await
}

pub(in crate::node::runtime) async fn reconcile(
    profile: &DeploymentProfile,
    processes: &mut ProcessManager,
    intent: NodeServiceIntent,
) -> Result<Value> {
    execute_with_readiness(profile, processes, intent, false).await
}

async fn execute_with_readiness(
    profile: &DeploymentProfile,
    processes: &mut ProcessManager,
    intent: NodeServiceIntent,
    wait_initial_ready: bool,
) -> Result<Value> {
    validate(&intent)?;
    let configuration = super::composition::compose(profile, &intent)?;
    super::policy::validate(&profile.paths.data_root, &intent, &configuration)?;
    let binding: NodeBinding =
        durable::read(&profile.paths.data_root.join("node-binding.json"))?.ok_or("node is unbound")?;
    if binding.node_id != intent.node_id || binding.bootstrap.cluster_id != intent.cluster_id {
        return Err("service intent belongs to another node or cluster".into());
    }
    let directory = profile.paths.data_root.join("services").join(&intent.service_id);
    let state = directory.join("execution.json");
    let previous = durable::read::<Execution>(&state)?;
    if super::receipt::completed_kv_stop(profile, processes, &binding, &intent, previous.as_ref())? {
        return Ok(json!({"pid": null, "operation_id": intent.operation_id}));
    }
    tokio::time::timeout(Duration::from_secs(3), super::super::verify_binding(&binding)).await??;
    verify_intent(&binding, &intent).await?;
    let process_id = if intent.kind == "kv" {
        "kv"
    } else {
        &intent.service_id
    };
    std::fs::create_dir_all(&directory)?;
    let Replay {
        mut attempts,
        continuing,
        completed,
    } = replay(previous.as_ref(), &binding, &intent, processes, process_id)?;
    if completed {
        return Ok(json!({"pid": processes.pid(process_id), "operation_id": intent.operation_id}));
    }
    if matches!(
        intent.action,
        NodeServiceAction::Start | NodeServiceAction::Restart
    ) && !continuing
    {
        super::dependencies::committed_ready(profile, &intent, &binding)
            .await
            .map_err(|error| crowdb_console_shared::error::Error::DependenciesNotReady(error.to_string()))?;
        if attempts >= 5 {
            return Err(
                "service operation exceeded its durable restart budget; use explicit service controls".into(),
            );
        }
        attempts += 1;
    }
    durable::write(
        &state,
        &Execution {
            intent: intent.clone(),
            bootstrap: Some(binding.bootstrap.clone()),
            complete: false,
            pid: None,
            attempts,
            error: None,
        },
    )?;
    let result = if continuing {
        ready_while_running(profile, processes, &intent, process_id, wait_initial_ready)
            .await
            .map(|()| processes.pid(process_id))
    } else {
        apply(
            profile,
            processes,
            &binding,
            &intent,
            &configuration,
            process_id,
            wait_initial_ready,
        )
        .await
    };
    let (complete, pid, error) = match &result {
        Ok(pid) => (true, *pid, None),
        Err(error) => (
            false,
            processes.pid(process_id),
            Some(bounded_error(&error.to_string())),
        ),
    };
    durable::write(
        &state,
        &Execution {
            intent: intent.clone(),
            bootstrap: Some(binding.bootstrap.clone()),
            complete,
            pid,
            attempts: if complete { 0 } else { attempts },
            error,
        },
    )?;
    result?;
    Ok(json!({"pid": pid, "operation_id": intent.operation_id}))
}

#[derive(Default)]
struct Replay {
    attempts: u32,
    continuing: bool,
    completed: bool,
}

fn replay(
    previous: Option<&Execution>,
    binding: &NodeBinding,
    intent: &NodeServiceIntent,
    processes: &mut ProcessManager,
    process_id: &str,
) -> Result<Replay> {
    let Some(previous) = previous.filter(|previous| previous.intent.operation_id == intent.operation_id)
    else {
        return Ok(Replay::default());
    };
    if previous.intent != *intent {
        return Err("operation identity reused with other inputs".into());
    }
    if previous
        .bootstrap
        .as_ref()
        .is_some_and(|bootstrap| bootstrap != &binding.bootstrap)
    {
        return Err("service execution belongs to another bootstrap".into());
    }
    let continuing = matches!(
        intent.action,
        NodeServiceAction::Start | NodeServiceAction::Restart
    ) && processes.owns(process_id)
        && processes.alive(process_id)?;
    let completed = previous.complete
        && previous.bootstrap.as_ref() == Some(&binding.bootstrap)
        && previous.pid == processes.pid(process_id)
        && (previous.pid.is_none() || (processes.owns(process_id) && processes.alive(process_id)?));
    Ok(Replay {
        attempts: previous.attempts,
        continuing,
        completed,
    })
}

async fn apply(
    profile: &DeploymentProfile,
    processes: &mut ProcessManager,
    binding: &NodeBinding,
    intent: &NodeServiceIntent,
    configuration: &str,
    process_id: &str,
    wait_initial_ready: bool,
) -> Result<Option<u32>> {
    // Fence the admitted operation immediately before disrupting its service.
    // KV may provide the authority being read, so verify while it is still live.
    verify_intent(binding, intent).await?;
    if processes.owns(process_id) {
        processes.stop(process_id, Duration::from_secs(10)).await?;
    }
    let pid = if matches!(
        intent.action,
        NodeServiceAction::Start | NodeServiceAction::Restart
    ) {
        if intent.kind == "kv" {
            let accepted = durable::read::<super::super::AcceptedNode>(
                &profile.paths.data_root.join("accepted-node.json"),
            )?
            .ok_or("KV acceptance is absent")?;
            super::super::start_kv(profile, processes, &accepted).await?;
            processes.pid("kv")
        } else {
            let mut service = service(profile, &intent.kind)?;
            let physical_host = service.env.get("CROWDB_PHYSICAL_HOST_ID").cloned();
            service.id.clone_from(&intent.service_id);
            let config = profile
                .paths
                .data_root
                .join("services")
                .join(&intent.service_id)
                .join("service.toml");
            durable::write_bytes(&config, configuration.as_bytes())?;
            service.args = vec!["--config".into(), config.to_string_lossy().into_owned()];
            service.env = intent.environment.clone();
            if let Some(host) = physical_host {
                service.env.insert("CROWDB_PHYSICAL_HOST_ID".into(), host);
            }
            let logs = profile.paths.log_root.join(&intent.service_id);
            if matches!(intent.kind.as_str(), "diskdb" | "diskio" | "chunkdb" | "chunk-kv") {
                service
                    .args
                    .extend(["--log-dir".into(), logs.to_string_lossy().into_owned()]);
            }
            if intent.kind == "access" {
                service.env.insert(
                    "CROWDB_ACCESS_LOG_DIR".into(),
                    logs.to_string_lossy().into_owned(),
                );
                let credentials = crate::ServerCredentials::load_existing(&profile.paths.data_root)?;
                for line in credentials.server_env().lines() {
                    if let Some((name, value)) = line.split_once('=') {
                        service.env.insert(name.into(), value.into());
                    }
                }
            }
            let pid = processes
                .start(&service, &std::collections::BTreeMap::new())
                .await?;
            if wait_initial_ready {
                wait_ready(profile, processes, intent, STARTUP_WINDOW).await?;
            } else {
                // Recovery observes once per pass. A live child retains its
                // durable launch attempt while health and control make progress.
                observe_ready(profile, intent).await?;
            }
            Some(pid)
        }
    } else {
        None
    };
    Ok(pid)
}

/// Readiness of a service whose process already runs. The startup window
/// belongs to the launch, whoever made it: a command that finds the process
/// started by the background pass waits for what is left of the window, and
/// after it every caller observes once.
async fn ready_while_running(
    profile: &DeploymentProfile,
    processes: &mut ProcessManager,
    intent: &NodeServiceIntent,
    process_id: &str,
    wait_initial_ready: bool,
) -> Result<()> {
    let left = if wait_initial_ready && intent.kind != "kv" {
        STARTUP_WINDOW.saturating_sub(processes.running_for(process_id).unwrap_or(STARTUP_WINDOW))
    } else {
        Duration::ZERO
    };
    if left.is_zero() {
        observe_ready(profile, intent).await
    } else {
        wait_ready(profile, processes, intent, left).await
    }
}

// A live process has already had its initial startup window. Later health
// observations must yield after one probe so control requests can make progress.
async fn observe_ready(profile: &DeploymentProfile, intent: &NodeServiceIntent) -> Result<()> {
    let service = if intent.kind == "kv" {
        super::super::service(profile, "kv")?
    } else {
        super::super::probes::for_intent(profile, intent)?
    };
    crate::ProbeExecutor::new(intent.kind == "diskio")?
        .probe_service(&service, &std::collections::BTreeMap::new())
        .await
        .map_err(|error| format!("managed service {} readiness failed: {error}", intent.service_id).into())
}

async fn wait_ready(
    profile: &DeploymentProfile,
    processes: &mut ProcessManager,
    intent: &NodeServiceIntent,
    window: Duration,
) -> Result<()> {
    let service = super::super::probes::for_intent(profile, intent)?;
    let probes = crate::ProbeExecutor::new(intent.kind == "diskio")?;
    let environment = std::collections::BTreeMap::new();
    // Each probe is bounded by its own timeout. The window is checked after a
    // probe, so that a caller left with little of it still gets one answer.
    let until = tokio::time::Instant::now() + window;
    loop {
        if !processes.alive(&intent.service_id)? {
            let status = processes.exit_status(&intent.service_id)?;
            let code = status.and_then(|status| status.code());
            return Err(format!(
                "managed service exited before readiness: node={} service={} exit_code={} exit_status={}",
                intent.node_id,
                intent.service_id,
                code.map_or_else(|| "unknown".into(), |code| code.to_string()),
                status.map_or_else(|| "unknown".into(), |status| status.to_string())
            )
            .into());
        }
        match probes.probe_service(&service, &environment).await {
            Ok(()) => return Ok(()),
            Err(error) if tokio::time::Instant::now() >= until => {
                return Err(
                    format!("managed service {} readiness failed: {error}", intent.service_id).into(),
                );
            }
            Err(_) => {}
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn verify_intent(binding: &NodeBinding, intent: &NodeServiceIntent) -> Result<()> {
    let client = crowdb_paxos_kv_client::PaxosKvClient::new(crowdb_paxos_kv_client::ClientConfig::new(
        binding.management_seeds.clone(),
    ));
    let key = format!("/deployment/services/{}/{}", intent.node_id, intent.service_id);
    let outcome = tokio::time::timeout(
        Duration::from_secs(3),
        client.get(
            0,
            0,
            key.as_bytes(),
            crowdb_paxos_kv_client::ReadMode::Linearizable,
            None,
        ),
    )
    .await??;
    let crowdb_paxos_kv_client::GetOutcome::Found { value, .. } = outcome else {
        return Err("service intent is not committed".into());
    };
    let current: NodeServiceIntent = serde_json::from_slice(&value)?;
    if &current != intent {
        return Err("service intent was superseded".into());
    }
    Ok(())
}

fn validate(intent: &NodeServiceIntent) -> Result<()> {
    if uuid::Uuid::parse_str(&intent.operation_id)?.is_nil()
        || intent.service_id.is_empty()
        || intent.service_id.len() > 80
        || intent
            .service_id
            .bytes()
            .any(|byte| !byte.is_ascii_alphanumeric() && !b"-_".contains(&byte))
        || !["kv", "diskdb", "diskio", "chunkdb", "chunk-kv", "access"].contains(&intent.kind.as_str())
        || intent.configuration.len() > 32768
    {
        return Err("invalid managed service intent".into());
    }
    if intent.environment.iter().any(|(name, value)| {
        ![
            "CROWDB_S3_PUBLIC_URI",
            "CROWDB_ICEBERG_PUBLIC_URI",
            "CROWDB_DATASET_PUBLIC_URI",
            "CROWDB_ACCESS_HEALTH_LISTEN",
        ]
        .contains(&name.as_str())
            || value.len() > 4096
    }) {
        return Err("service environment contains unsupported or private settings".into());
    }
    if matches!(
        intent.action,
        NodeServiceAction::Start | NodeServiceAction::Restart
    ) {
        let _: toml::Value = toml::from_str(&intent.configuration)?;
    }
    Ok(())
}
