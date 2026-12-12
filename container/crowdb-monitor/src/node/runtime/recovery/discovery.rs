// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Discovery supplies hints; only pinned SSH proofs enter the local route view.

mod round;
use super::super::{durable, AcceptedNode, Result};
use crowdb_console_shared::{
    deployment::{recovery::MemberTrust, PreparedBootstrap},
    ConsoleConfig,
};
use crowdb_protocol::mgmt::node::{
    recovery::{MemberEndpoint, MemberEndpoints, VerifiedMemberEndpoint},
    CandidateSnapshot,
};
use futures::{stream::FuturesUnordered, StreamExt};
use round::Round;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

pub(in crate::node::runtime) struct Worker(tokio::task::JoinHandle<()>);
impl Drop for Worker {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub(in crate::node::runtime) fn start(
    root: std::path::PathBuf,
    port: u16,
    web_port: u16,
    refresh_interval: Duration,
) -> Worker {
    Worker(tokio::spawn(async move {
        let mut tick = tokio::time::interval(refresh_interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut previous = None;
        let mut authority = tokio::task::JoinSet::new();
        loop {
            tick.tick().await;
            if let Err(error) = refresh(&root, port, web_port, &mut previous, &mut authority).await {
                tracing::debug!(%error, "member endpoint recovery is pending");
            }
        }
    }))
}

pub(super) fn now_ms() -> Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_millis()
        .try_into()?)
}

/// The candidates the local discovery service has seen.
async fn candidates(port: u16) -> Result<CandidateSnapshot> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(1))
        .build()?;
    let response = client
        .get(format!("http://127.0.0.1:{port}/candidates"))
        .send()
        .await?
        .error_for_status()?;
    if response.content_length().is_some_and(|size| size > 1024 * 1024) {
        return Err("candidate reply too large".into());
    }
    Ok(response.json().await?)
}

/// The proofs of the round before, when they belong to this bootstrap and
/// this boot of the observer; otherwise a snapshot without members.
fn carried(
    previous: Option<MemberEndpoints>,
    accepted: &AcceptedNode,
    local: &MemberEndpoint,
    now: u64,
) -> MemberEndpoints {
    previous
        .filter(|s| s.bootstrap == accepted.bootstrap && s.observer.endpoint.boot_id == local.boot_id)
        .unwrap_or_else(|| MemberEndpoints {
            version: 2,
            bootstrap: accepted.bootstrap.clone(),
            observer: VerifiedMemberEndpoint {
                endpoint: local.clone(),
                verified_at_unix_ms: now,
            },
            members: Vec::new(),
            conflicts: Vec::new(),
        })
}

async fn refresh(
    root: &Path,
    port: u16,
    web_port: u16,
    previous: &mut Option<MemberEndpoints>,
    authority: &mut tokio::task::JoinSet<()>,
) -> Result<()> {
    let Some(accepted) = durable::read::<AcceptedNode>(&root.join("accepted-node.json"))? else {
        return Ok(());
    };
    if super::super::admission::is_cancelled(root, &accepted)
        || root
            .join(format!(
                "retired-bootstrap-{}.json",
                accepted.bootstrap.operation_id
            ))
            .exists()
    {
        return Err("member recovery is retired".into());
    }
    super::check(root, &accepted)?;
    let operation = PreparedBootstrap::load(&root.join("prepared-bootstrap.json"))?;
    let (trust, config) = super::confirmed::contacts(root, &operation)?;
    let local = super::identity(root)?.endpoint;
    let nodes = destinations(root, &config, &trust, &local, candidates(port).await?)?;
    let mut rounds = BTreeMap::<u64, Round>::new();
    for node in &nodes {
        rounds.entry(node.id).or_default().pending += 1;
    }
    let mut probes: FuturesUnordered<_> = nodes
        .iter()
        .map(|node| {
            let trust = &trust;
            async move {
                let proof = match trust.endpoint(node).await {
                    Ok(mut identity) => {
                        // The SSH peer may advertise other interfaces. Only this
                        // address was used to authenticate this incarnation.
                        identity.endpoint.addresses = vec![node.host.parse()?];
                        Some(VerifiedMemberEndpoint {
                            endpoint: identity.endpoint,
                            verified_at_unix_ms: now_ms()?,
                        })
                    }
                    Err(_) => None,
                };
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>((node.id, proof))
            }
        })
        .collect();
    let now = now_ms()?;
    let mut snapshot = carried(previous.take(), &accepted, &local, now);
    snapshot.members.retain(|proof| {
        trust
            .members
            .iter()
            .any(|p| proof.endpoint.node_id == p.node_id && proof.endpoint.discovery_id == p.discovery_id)
    });
    // The monitor can prove its own identity immediately. Its addresses,
    // including aliases, only enter the routing table after pinned SSH.
    publish(root, &accepted, &mut snapshot)?;
    // Coalesce completions on the KV reader's one-second polling cadence.
    // Pending identities keep only their last independently dated proof.
    let period = Duration::from_secs(1);
    let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut changed = false;
    while !probes.is_empty() {
        tokio::select! {
            Some(reply) = probes.next() => {
                let (id, proof) = reply?;
                let old = snapshot.member(local.node_id).map(|p| p.endpoint.clone());
                let round = rounds.get_mut(&id).expect("probe belongs to a member round");
                round.observe(&mut snapshot, id, proof);
                if id == local.node_id {
                    let current = snapshot.member(id).map(|p| &p.endpoint);
                    if current != old.as_ref() || snapshot.conflicts.contains(&local.discovery_id) {
                        authority.abort_all();
                        publish(root, &accepted, &mut snapshot)?;
                    }
                }
                changed = true;
            },
            _ = tick.tick(), if changed => {
                publish(root, &accepted, &mut snapshot)?;
                changed = false;
            }
        }
    }
    publish(root, &accepted, &mut snapshot)?;
    *previous = Some(snapshot.clone());
    // A slow authority must not postpone the next round of SSH proofs.
    while authority.try_join_next().is_some() {}
    if authority.is_empty() {
        let root = root.to_owned();
        authority.spawn(async move {
            Box::pin(super::authority_refresh::run(
                super::publication::reconcile(&root, &operation, &snapshot, &config, web_port),
                super::confirmed::refresh(&root, &accepted),
            ))
            .await;
        });
    }
    Ok(())
}

fn publish(root: &Path, accepted: &AcceptedNode, snapshot: &mut MemberEndpoints) -> Result<()> {
    let identity = super::identity(root)?;
    if identity.binding.bootstrap != accepted.bootstrap
        || identity.endpoint.boot_id != snapshot.observer.endpoint.boot_id
    {
        return Err("local recovery identity changed during verification".into());
    }
    let now = now_ms()?;
    snapshot.observer = VerifiedMemberEndpoint {
        endpoint: identity.endpoint,
        verified_at_unix_ms: now,
    };
    snapshot.members.retain(|proof| proof.is_fresh(now));
    durable::write(&root.join("member-endpoints.json"), snapshot)?;
    Ok(())
}

fn destinations(
    root: &Path,
    config: &ConsoleConfig,
    trust: &MemberTrust,
    local: &MemberEndpoint,
    snapshot: CandidateSnapshot,
) -> Result<Vec<crowdb_console_shared::config::NodeEntry>> {
    let mut probes = Vec::new();
    let mut destinations = BTreeSet::new();
    // Discovery filters this node's own advertisements. After an address
    // change the retained topology may contain only its unreachable old IP.
    for &host in local.addresses.iter().take(16) {
        if destinations.insert((local.node_id, host)) {
            probes.push(probe_node(root, config, local.node_id, host)?);
        }
    }
    for candidate in snapshot.nodes.into_iter().take(128) {
        let Some(member) = trust
            .members
            .iter()
            .find(|member| member.discovery_id == candidate.advertisement.discovery_id)
        else {
            continue;
        };
        if candidate.advertisement.cluster_id.as_deref() != Some(trust.bootstrap.cluster_id.as_str()) {
            continue;
        }
        for endpoint in candidate.advertisement.monitor_endpoints.iter().take(16) {
            let Ok(url) = reqwest::Url::parse(endpoint) else {
                continue;
            };
            let Some(host) = url
                .host_str()
                .and_then(|host| host.trim_matches(['[', ']']).parse::<std::net::IpAddr>().ok())
            else {
                continue;
            };
            if destinations.len() >= 64 || !destinations.insert((member.node_id, host)) {
                continue;
            }
            probes.push(probe_node(root, config, member.node_id, host)?);
        }
    }
    // Fresh discovery gets the bounded probe budget first so retained old
    // addresses cannot crowd out a changed IP. Retained addresses are hints too: pinned SSH still proves the member
    // before a route is published. Recovery must not depend on multicast or
    // on Group 0 already being available after its majority restarts.
    for member in trust.members.iter().take(64) {
        if destinations.len() >= 64 {
            break;
        }
        let node = config.node(member.node_id).ok_or("member topology is absent")?;
        if let Ok(host) = node.host.parse::<std::net::IpAddr>() {
            if destinations.insert((member.node_id, host)) {
                probes.push(probe_node(root, config, member.node_id, host)?);
            }
        }
    }
    Ok(probes)
}

fn probe_node(
    root: &Path,
    config: &ConsoleConfig,
    node_id: u64,
    host: std::net::IpAddr,
) -> Result<crowdb_console_shared::config::NodeEntry> {
    let mut node = config.node(node_id).cloned().ok_or("member topology is absent")?;
    node.host = host.to_string();
    node.ssh_password = None;
    node.ssh_key = Some(root.join("ssh/id_ed25519").to_string_lossy().into_owned());
    Ok(node)
}

#[cfg(feature = "test-util")]
/// # Errors
/// Rejects trusted members missing from the retained topology.
pub fn member_recovery_destinations_for_tests(
    root: &Path,
    config: &ConsoleConfig,
    trust: &MemberTrust,
    local: &MemberEndpoint,
    snapshot: CandidateSnapshot,
) -> Result<Vec<crowdb_console_shared::config::NodeEntry>> {
    destinations(root, config, trust, local, snapshot)
}
