// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! kv-server keep-alive loop.
//!
//! Registers the instance under `/srv/kv-server/<instance_id>` in
//! group 0 via `ServiceRegistryClient` and heartbeats periodically.
//! On shutdown, the loop unregisters (clean shutdown).

use std::sync::Arc;
use std::time::Duration;

use crowdb_paxos_kv_client::{ClientConfig, PaxosKvClient, ServiceRegistryClient};
use crowdb_protocol::common::HostedGroup;
use tokio::task::JoinHandle;
use tracing::{debug, info, info_span, warn, Instrument};

use crate::store_registry::PaxosKvStoreRegistry;

/// When this server rewrites its registration in Group 0 and how long
/// readers count each heartbeat as live.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeepAliveTiming {
    /// Interval between two heartbeats.
    pub interval: Duration,
    /// Interval between attempts while a heartbeat is not written.
    pub retry: Duration,
    /// Written into the registration: readers count it as live this long
    /// after a heartbeat. It exceeds `interval + retry` plus the time Group 0
    /// takes to elect a leader: a heartbeat that falls due while Group 0 has
    /// no leader is written on the first retry after the election, before
    /// the registration expires.
    pub ttl: Duration,
}

impl KeepAliveTiming {
    /// `election` is the longest Group 0 stays without a leader after it
    /// loses one: its lease duration plus the upper election timeout.
    ///
    /// # Errors
    /// Rejects a zero interval and a TTL that a heartbeat missed during a
    /// Group 0 election outlives.
    pub fn new(
        interval: Duration,
        retry: Duration,
        ttl: Duration,
        election: Duration,
    ) -> Result<Self, String> {
        if interval.is_zero() || retry.is_zero() {
            return Err("keep-alive interval and retry interval must be positive".into());
        }
        if ttl <= interval + retry + election {
            return Err(format!(
                "keep-alive TTL {ttl:?} must exceed the heartbeat interval {interval:?} plus the retry interval {retry:?} plus the Group 0 election time {election:?}"
            ));
        }
        Ok(Self { interval, retry, ttl })
    }
}

/// Keep-alive loop handle. Call `stop` to unregister and terminate the
/// background task.
pub struct KeepAliveLoop {
    handle: Option<JoinHandle<()>>,
    stop_tx: Option<tokio::sync::oneshot::Sender<()>>,
}

impl KeepAliveLoop {
    /// Spawn the keep-alive background task.
    ///
    /// The loop registers immediately, then heartbeats every
    /// `interval_secs`. It reads `hosted_stores` / `hosted_groups`
    /// from the registry each tick so the record reflects live state.
    pub fn spawn(
        registry: Arc<PaxosKvStoreRegistry>,
        identity: crowdb_protocol::common::KvServerIdentity,
        rpc_endpoint: String,
        group0_endpoint: &str,
        group0_management_seeds: Vec<String>,
        data_root: String,
        timing: KeepAliveTiming,
    ) -> Self {
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
        let instance_id = identity.instance_id;
        let ep = group0_endpoint.to_string();
        // Before Group 0 exists, this node can seed its own RPC endpoint.
        // Once Group 0 exists, use its management seeds for discovery.
        let bootstrap_local = group0_management_seeds.is_empty();
        let mut mgmt_seeds = if bootstrap_local {
            vec![rpc_endpoint.clone()]
        } else {
            group0_management_seeds
        };
        // The local management listener survives a complete address change.
        // Retained peer seeds can all be unreachable before the first fresh
        // registration enables normal committed endpoint publication.
        if !mgmt_seeds.contains(&rpc_endpoint) {
            mgmt_seeds.insert(0, rpc_endpoint.clone());
        }
        let handle = tokio::spawn(
            async move {
                let kv_client = PaxosKvClient::new(ClientConfig::new(mgmt_seeds.clone()));
                if bootstrap_local {
                    kv_client.seed_leader(0, 0, ep);
                }
                let svc = ServiceRegistryClient::new(kv_client).with_registration_ttl(timing.ttl);
                let mut discovered_seeds = Vec::new();
                let mut stop_rx = stop_rx;

                let registration_started = tokio::time::Instant::now();
                let initial = tokio::select! {
                    biased;
                    _ = &mut stop_rx => None,
                    registered = initial_register(
                        &registry,
                        &svc,
                        bootstrap_local,
                        &mgmt_seeds,
                        &mut discovered_seeds,
                        identity,
                        &rpc_endpoint,
                        &data_root,
                    ) => Some(registered),
                };
                let Some(mut registered) = initial else {
                    return;
                };

                let retry_interval = timing.retry;
                let regular_interval = timing.interval;
                // The value is stamped before discovery and RPC retries. Starting
                // its interval after completion would add that latency to its age.
                let mut ticker = tokio::time::interval_at(
                    registration_started + if registered { regular_interval } else { retry_interval },
                    if registered { regular_interval } else { retry_interval },
                );
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

                // A missed heartbeat is retried at the short interval: waiting a
                // regular interval would let the registration outlive its TTL.
                let mut on_schedule = registered;
                loop {
                    tokio::select! {
                        biased;
                        _ = &mut stop_rx => {
                            unregister_best_effort(&svc, instance_id, registered).await;
                            break;
                        }
                        _ = ticker.tick() => {
                            let attempt = tokio::select! {
                                biased;
                                _ = &mut stop_rx => None,
                                sent = send_heartbeat(
                                    &registry,
                                    &svc,
                                    bootstrap_local,
                                    &mgmt_seeds,
                                    &mut discovered_seeds,
                                    identity,
                                    &rpc_endpoint,
                                    &data_root,
                                    registered,
                                ) => Some(sent),
                            };
                            let Some(sent) = attempt else {
                                unregister_best_effort(&svc, instance_id, registered).await;
                                break;
                            };
                            if sent.is_some() && !registered {
                                registered = true;
                                info!(instance_id, "keep-alive: registered");
                            }
                            if sent.is_some() != on_schedule {
                                on_schedule = sent.is_some();
                                ticker = match sent {
                                    Some(started) => tokio::time::interval_at(started + regular_interval, regular_interval),
                                    None => {
                                        tokio::time::interval_at(tokio::time::Instant::now() + retry_interval, retry_interval)
                                    }
                                };
                                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                            }
                        }
                    }
                }
            }
            .instrument(info_span!("keepalive", instance_id)),
        );
        Self {
            handle: Some(handle),
            stop_tx: Some(stop_tx),
        }
    }

    /// Stop the loop and unregister. Returns once the task has exited.
    pub async fn stop(mut self) {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
        if let Some(h) = self.handle.take() {
            let _ = h.await;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn initial_register(
    registry: &PaxosKvStoreRegistry,
    svc: &ServiceRegistryClient,
    bootstrap_local: bool,
    mgmt_seeds: &[String],
    discovered_seeds: &mut Vec<String>,
    identity: crowdb_protocol::common::KvServerIdentity,
    rpc_endpoint: &str,
    data_root: &str,
) -> bool {
    let discovery_ready =
        !bootstrap_local || refresh_discovery(registry, svc, mgmt_seeds, discovered_seeds).await;
    let (stores, groups) = hosted_summary(registry);
    if !discovery_ready {
        false
    } else if let Err(e) = svc
        .register_kv_server(identity, rpc_endpoint, &stores, &groups, "ok", data_root)
        .await
    {
        warn!(error = %e, "keep-alive: initial register failed");
        false
    } else {
        info!(instance_id = identity.instance_id, "keep-alive: registered");
        true
    }
}

#[allow(clippy::too_many_arguments)]
async fn send_heartbeat(
    registry: &PaxosKvStoreRegistry,
    svc: &ServiceRegistryClient,
    bootstrap_local: bool,
    mgmt_seeds: &[String],
    discovered_seeds: &mut Vec<String>,
    identity: crowdb_protocol::common::KvServerIdentity,
    rpc_endpoint: &str,
    data_root: &str,
    registered: bool,
) -> Option<tokio::time::Instant> {
    if bootstrap_local && !refresh_discovery(registry, svc, mgmt_seeds, discovered_seeds).await {
        return None;
    }
    heartbeat(registry, svc, identity, rpc_endpoint, data_root, registered).await
}

async fn unregister_best_effort(svc: &ServiceRegistryClient, instance_id: u64, registered: bool) {
    if !registered {
        return;
    }
    info!(instance_id, "keep-alive: shutting down; unregistering");
    // Best-effort unregister: if group-0 is unreachable (e.g. this server
    // hosts group-0 and is shutting down its own RPC stack), the registry
    // entry expires via heartbeat TTL anyway. Keep the timeout short so
    // shutdown isn't blocked by a dead RPC endpoint.
    match tokio::time::timeout(
        tokio::time::Duration::from_millis(100),
        svc.unregister("kv-server", instance_id),
    )
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            warn!(error = %e, "keep-alive: unregister failed");
        }
        Err(_) => {
            warn!(instance_id, "keep-alive: unregister timed out");
        }
    }
}

/// Send one heartbeat. Returns when it was stamped, or `None` when it failed.
async fn heartbeat(
    registry: &PaxosKvStoreRegistry,
    service: &ServiceRegistryClient,
    identity: crowdb_protocol::common::KvServerIdentity,
    rpc_endpoint: &str,
    data_root: &str,
    registered: bool,
) -> Option<tokio::time::Instant> {
    let (stores, groups) = hosted_summary(registry);
    let started = tokio::time::Instant::now();
    match service
        .heartbeat_kv_server(identity, rpc_endpoint, &stores, &groups, "ok", data_root)
        .await
    {
        Ok(()) => Some(started),
        Err(error) => {
            if registered {
                warn!(%error, "keep-alive: heartbeat failed");
            } else {
                debug!(%error, "keep-alive: registration retry failed");
            }
            None
        }
    }
}

async fn refresh_discovery(
    registry: &PaxosKvStoreRegistry,
    service: &ServiceRegistryClient,
    bootstrap_seeds: &[String],
    current: &mut Vec<String>,
) -> bool {
    match super::discovery::load(&registry.config.config_root).await {
        Ok(Some(seeds)) if seeds != *current => {
            service.kv().set_mgmt_seeds(seeds.clone());
            if let Err(error) = service.kv().refresh_topology().await {
                debug!(%error, "keep-alive: discovery unavailable; deferring registration");
                return false;
            }
            *current = seeds;
            true
        }
        Ok(Some(_)) => true,
        Ok(None) => {
            let Some(group) = registry.get_store(0).and_then(|store| store.get_group(0)) else {
                return false;
            };
            // Bootstrap membership is wired before election. Resolve its
            // elected leader before sending the first registration write.
            if group.leader_id() == 0 {
                return false;
            }
            if current.is_empty() {
                if let Err(error) = service.kv().refresh_topology().await {
                    debug!(%error, "keep-alive: bootstrap leader unavailable; deferring registration");
                    return false;
                }
                *current = bootstrap_seeds.to_vec();
            }
            true
        }
        Err(error) => {
            warn!(%error, "keep-alive: discovery hints unreadable; deferring registration");
            false
        }
    }
}

impl Drop for KeepAliveLoop {
    fn drop(&mut self) {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
        if let Some(h) = self.handle.take() {
            h.abort();
        }
    }
}

/// Collect hosted store IDs and group IDs from the registry.
fn hosted_summary(registry: &PaxosKvStoreRegistry) -> (Vec<u64>, Vec<HostedGroup>) {
    let stores: Vec<u64> = registry.store_ids();
    let mut groups: Vec<HostedGroup> = Vec::new();
    for &sid in &stores {
        if let Some(store) = registry.get_store(sid) {
            for gid in store.group_ids() {
                groups.push(HostedGroup {
                    store_id: sid,
                    group_id: gid,
                });
            }
        }
    }
    (stores, groups)
}
