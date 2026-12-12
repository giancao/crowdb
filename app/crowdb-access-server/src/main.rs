// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#[cfg(feature = "s3")]
use std::sync::Arc;
#[cfg(feature = "s3")]
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[cfg(feature = "s3")]
use crowdb_access_s3::auth::{
    CredentialCache, CredentialCipher, MasterKey, RequestAuthenticator, SigV4Verifier,
    TrustedNetworkAuthenticator,
};
#[cfg(feature = "s3")]
use crowdb_access_s3::execution::S3WritePolicy;
#[cfg(feature = "s3")]
use crowdb_access_s3::metadata::TenantId;
#[cfg(feature = "s3")]
use crowdb_access_s3::metrics::{DependencyHealth, S3Health, S3Metrics};
#[cfg(feature = "s3")]
use crowdb_access_s3::native_buffer::NativeBodyAllocator;
#[cfg(feature = "s3")]
use crowdb_access_s3::storage::{S3LargeWriteSettings, S3WriteSettings};
use crowdb_access_server::config::load_args;
#[cfg(feature = "s3")]
use crowdb_access_server::config::AccessConfig;
#[cfg(feature = "s3")]
use crowdb_access_server::credentials::CredentialAuthority;
#[cfg(feature = "s3")]
use crowdb_access_server::s3::{
    serve, AccessHealthHandler, ProductionS3Operations, S3Dispatcher, S3ServiceConfig,
};
#[cfg(feature = "s3")]
use crowdb_access_server::storage::S3StorageClients;
#[cfg(feature = "s3")]
use crowdb_paxos_kv_client::{ClientConfig as KvConfig, PaxosKvClient};
#[cfg(feature = "s3")]
use tokio::net::TcpListener;
#[cfg(feature = "s3")]
use tokio::sync::watch;

#[tokio::main]
#[allow(clippy::too_many_lines)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (access_config, mut args) = load_args(std::env::args().skip(1).collect())?;
    init_access_logging(access_config.common.log_dir.as_deref().unwrap_or_default())?;
    if args.first().is_some_and(|arg| arg == "dataset") {
        return crowdb_access_server::dataset::run_configured(&access_config, &args[1..], async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
        .map_err(|error| -> Box<dyn std::error::Error> { error });
    }
    if args.first().is_some_and(|arg| arg == "iceberg") {
        return crowdb_access_server::iceberg::run_configured(access_config, &args[1..], None)
            .await
            .map_err(|error| -> Box<dyn std::error::Error> { error });
    }
    let s3_only = args.first().is_some_and(|arg| arg == "s3");
    if s3_only {
        args.remove(0);
    }
    #[cfg(feature = "s3")]
    if matches!(
        args.first().map(String::as_str),
        Some("issue-user" | "ensure-user" | "lookup-user")
    ) {
        return issue_user(&args, &access_config).await;
    }
    #[cfg(feature = "s3")]
    if !args.is_empty() {
        return Err("unexpected S3 server arguments".into());
    }
    #[cfg(feature = "s3")]
    if !s3_only && access_config.s3.listen.is_none() {
        return Err("S3 listen address is required when starting both access listeners".into());
    }
    #[cfg(feature = "s3")]
    if s3_only {
        run_s3(&access_config, None).await?;
    } else {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let s3 = run_s3(&access_config, Some(shutdown_rx.clone()));
        let iceberg = crowdb_access_server::iceberg::run_configured(
            access_config.clone(),
            &args,
            Some(shutdown_rx.clone()),
        );
        if access_config.dataset.listen.is_some() {
            let dataset = crowdb_access_server::dataset::run_configured(
                &access_config,
                &args,
                wait_for_shutdown(Some(shutdown_rx)),
            );
            Box::pin(crowdb_access_server::listeners::run_three(
                s3,
                async {
                    iceberg
                        .await
                        .map_err(|error| -> Box<dyn std::error::Error> { error })
                },
                async {
                    dataset
                        .await
                        .map_err(|error| -> Box<dyn std::error::Error> { error })
                },
                shutdown_tx,
            ))
            .await?;
        } else {
            Box::pin(crowdb_access_server::listeners::run_pair(
                s3,
                async {
                    iceberg
                        .await
                        .map_err(|error| -> Box<dyn std::error::Error> { error })
                },
                shutdown_tx,
            ))
            .await?;
        }
    }
    #[cfg(not(feature = "s3"))]
    crowdb_access_server::iceberg::run_configured(access_config, &args, None)
        .await
        .map_err(|error| -> Box<dyn std::error::Error> { error })?;
    Ok(())
}

fn init_access_logging(log_dir: &str) -> Result<(), std::io::Error> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .init();
    if !log_dir.is_empty() {
        std::fs::create_dir_all(log_dir)?;
    }
    crowdb_rpc_ffi::init_logging(
        log_dir,
        if log_dir.is_empty() { "warn" } else { "info" },
        30,
        5,
        "crowdb-access-rpc",
    );
    if !log_dir.is_empty() {
        crowdb_rpc_ffi::add_log_stderr("warn");
    }
    Ok(())
}

#[cfg(feature = "s3")]
async fn run_s3(
    access_config: &AccessConfig,
    shutdown: Option<watch::Receiver<bool>>,
) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(address) = access_config.s3.listen.clone() {
        let management_seeds = configured_management_seeds(access_config)?;
        let tenant_name = match &access_config.s3.tenant {
            Some(name) => name.clone(),
            None => required_env("CROWDB_S3_TENANT")?,
        };
        let tenant = TenantId::new(tenant_name.into_bytes())?;
        let secrets = crowdb_access_server::config::AccessSecrets::load(
            access_config.common.credentials_file.as_deref(),
        )?;
        let master_key = MasterKey::from_hex(secrets.required("CROWDB_S3_MASTER_KEY")?)?;
        let credential_cipher = Arc::new(CredentialCipher::new(&master_key));
        let continuation_key = credential_cipher.continuation_key().to_vec();
        let write_policies = s3_write_policies(access_config)?;
        let storage = S3StorageClients::connect_configured(
            access_config.chunk_io_config(management_seeds, write_policies.small),
            access_config.read.policy(),
            &access_config.common.chunk_kv_rpc,
            access_config.common.route_refresh_interval_ms,
        )
        .await?;
        let chunks = Arc::clone(&storage.chunks);
        let authority = Arc::new(CredentialAuthority::new(
            Arc::clone(&storage.control),
            Arc::clone(&credential_cipher),
        ));
        let (authenticator, credential_refresh, trusted_network) =
            authenticate_s3(access_config, &address, &authority).await?;
        let service_config = s3_service_config(
            access_config,
            tenant,
            continuation_key,
            S3WritePolicy {
                large_write: write_policies.large,
                threshold_ratio: write_policies.threshold_ratio,
            },
        );
        let metrics = Arc::new(S3Metrics::default());
        let cleanup_backlog_limit = configured_u64(
            access_config.s3.cleanup_backlog_limit,
            "CROWDB_S3_CLEANUP_BACKLOG_LIMIT",
        )?
        .unwrap_or(10_000);
        let health = Arc::new(S3Health::starting(cleanup_backlog_limit));
        let (operations, object_inspector) =
            configured_s3_operations(storage, service_config, Arc::clone(&metrics), &secrets)?;
        let expiry_task = start_multipart_expiry(Arc::clone(&operations));
        let cleanup_task = start_s3_cleanup(Arc::clone(&operations));
        let metadata_gc_task = start_s3_metadata_gc(Arc::clone(&operations));
        let native_budget = configured_usize(
            access_config.s3.native_budget_bytes,
            "CROWDB_S3_NATIVE_BUDGET_BYTES",
        )?
        .unwrap_or(256 * 1024 * 1024);
        let mut body_allocator = NativeBodyAllocator::new(native_budget, 1024 * 1024)?;
        if let Some(producer) = chunks.producer_allocator() {
            body_allocator = body_allocator.with_producer_allocator(producer)?;
        }
        let body_allocator = Arc::new(body_allocator);
        let handler = Arc::new(
            S3Dispatcher::new(
                authenticator,
                operations,
                metrics,
                "crowdb-access-server".into(),
                trusted_network,
            )
            .with_object_inspector(object_inspector)
            .with_native_body_allocator(body_allocator)
            .with_chunk_metrics(Arc::clone(&chunks))
            .with_health(Arc::clone(&health)),
        );
        let listener = TcpListener::bind(address).await?;
        let health_listener = bind_health_listener(access_config).await?;
        let health_handler = Arc::new(AccessHealthHandler(Arc::clone(&handler)));
        health.set_listener(DependencyHealth::Ready);
        let health_observer = handler.start_health_observer()?;
        let serve_result = crowdb_access_server::listeners::serve_s3(
            serve(listener, handler, wait_for_shutdown(shutdown.clone())),
            serve(health_listener, health_handler, wait_for_shutdown(shutdown)),
            chunks.wait_for_small_write_manager_failure(),
        )
        .await;
        health.stop();
        drop(health_observer);
        expiry_task.abort();
        cleanup_task.abort();
        metadata_gc_task.abort();
        let shutdown_result = chunks.shutdown_small_writes().await;
        if let Some(task) = credential_refresh {
            task.abort();
        }
        serve_result?;
        shutdown_result?;
    }
    Ok(())
}

#[cfg(feature = "s3")]
fn configured_management_seeds(config: &AccessConfig) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    if config.common.management_seeds.is_empty() {
        management_seeds()
    } else {
        Ok(config.common.management_seeds.clone())
    }
}

#[cfg(feature = "s3")]
async fn bind_health_listener(access_config: &AccessConfig) -> std::io::Result<TcpListener> {
    let address = access_config
        .health
        .listen
        .clone()
        .unwrap_or_else(|| format!("127.0.0.1:{}", crowdb_protocol::ACCESS_SERVER_HEALTH_HTTP_BASE));
    TcpListener::bind(address).await
}

#[cfg(feature = "s3")]
async fn wait_for_shutdown(mut shutdown: Option<watch::Receiver<bool>>) {
    if let Some(receiver) = shutdown.as_mut() {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            () = async {
                loop {
                    if *receiver.borrow() || receiver.changed().await.is_err() {
                        break;
                    }
                }
            } => {}
        }
    } else {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(feature = "s3")]
fn start_multipart_expiry(operations: Arc<ProductionS3Operations>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut sweep = operations.multipart_expiry_sweep();
        loop {
            let delay = match operations.expire_multipart_uploads(&mut sweep).await {
                Ok(step) => {
                    if step.expired > 0 {
                        tracing::debug!(count = step.expired, "expired S3 multipart sessions");
                    }
                    if step.more {
                        Duration::from_millis(50)
                    } else {
                        Duration::from_secs(15)
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "S3 multipart expiry window deferred; durable evidence retained");
                    Duration::from_millis(500)
                }
            };
            tokio::time::sleep(delay).await;
        }
    })
}

#[cfg(feature = "s3")]
fn start_s3_cleanup(operations: Arc<ProductionS3Operations>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut sweep = operations.cleanup_sweep();
        loop {
            let delay = match operations.reclaim_deleted_objects(&mut sweep).await {
                Ok(step) => {
                    if step.completed > 0 || step.quarantined > 0 {
                        tracing::debug!(
                            completed = step.completed,
                            quarantined = step.quarantined,
                            completed_bytes = step.completed_bytes,
                            "S3 deleted-object cleanup step finished"
                        );
                    }
                    if step.more {
                        Duration::from_millis(50)
                    } else {
                        Duration::from_secs(15)
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "S3 deleted-object cleanup deferred; durable records retained");
                    Duration::from_millis(500)
                }
            };
            tokio::time::sleep(delay).await;
        }
    })
}

#[cfg(feature = "s3")]
fn start_s3_metadata_gc(operations: Arc<ProductionS3Operations>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut sweep = operations.metadata_gc_sweep();
        loop {
            let delay = match operations.reclaim_obsolete_metadata(&mut sweep).await {
                Ok(step) => {
                    if step.freed > 0 || step.quarantined > 0 {
                        tracing::debug!(
                            freed = step.freed,
                            pinned = step.pinned,
                            quarantined = step.quarantined,
                            "S3 metadata GC step finished"
                        );
                    }
                    if step.throttled {
                        Duration::from_secs(2)
                    } else if step.more {
                        Duration::from_millis(100)
                    } else {
                        Duration::from_secs(60)
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "S3 metadata GC deferred; durable metadata retained");
                    Duration::from_secs(1)
                }
            };
            tokio::time::sleep(delay).await;
        }
    })
}

#[cfg(feature = "s3")]
async fn authenticate_s3(
    access: &AccessConfig,
    address: &str,
    authority: &Arc<CredentialAuthority>,
) -> Result<
    (
        Arc<dyn RequestAuthenticator>,
        Option<tokio::task::JoinHandle<()>>,
        bool,
    ),
    Box<dyn std::error::Error>,
> {
    let trusted_network = access.s3.trusted_network.unwrap_or(false);
    if trusted_network {
        tracing::warn!(%address, "starting S3 with explicit trusted-network authentication bypass");
        return Ok((Arc::new(TrustedNetworkAuthenticator::new()), None, true));
    }
    let cache = Arc::new(CredentialCache::new(90));
    refresh_credentials(authority, &cache).await?;
    let refresh_authority = Arc::clone(authority);
    let refresh_cache = Arc::clone(&cache);
    let task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(30));
        interval.tick().await;
        loop {
            interval.tick().await;
            if let Err(error) = refresh_credentials(&refresh_authority, &refresh_cache).await {
                tracing::error!(%error, "S3 credential refresh failed; cache will fail closed when stale");
            }
        }
    });
    let region = access
        .s3
        .region
        .clone()
        .or_else(|| std::env::var("CROWDB_S3_REGION").ok())
        .unwrap_or_else(|| "us-east-1".into());
    Ok((
        Arc::new(SigV4Verifier::new(cache, region, 900)),
        Some(task),
        false,
    ))
}

#[cfg(feature = "s3")]
fn s3_service_config(
    access: &AccessConfig,
    tenant: TenantId,
    continuation_key: Vec<u8>,
    write_policy: S3WritePolicy,
) -> S3ServiceConfig {
    let mut config = S3ServiceConfig::basic(tenant, continuation_key, write_policy);
    if let Some(limit) = access.s3.list_scan_items {
        config.list_scan_items = limit;
    }
    if let Some(limit) = access.s3.list_scan_bytes {
        config.list_scan_bytes = limit;
    }
    if let Some(ttl) = access.s3.continuation_ttl_seconds {
        config.continuation_ttl_seconds = ttl;
    }
    if let Some(grace_ms) = access.s3.cleanup_grace_ms {
        config.cleanup_grace_ms = grace_ms;
    }
    if let Some(items) = access.s3.cleanup_max_items_per_step {
        config.cleanup_max_items_per_step = items.max(1);
    }
    config
}

#[cfg(feature = "s3")]
fn s3_write_policies(
    access: &AccessConfig,
) -> Result<crowdb_access_s3::storage::S3WritePolicies, Box<dyn std::error::Error>> {
    let small = access.s3_small_write();
    Ok(S3WriteSettings {
        small: small.policy(),
        threshold_ratio: small.threshold_ratio,
        disk_block_bytes: small.disk_block_bytes,
        ec_data: configured_usize(access.s3.ec_data, "CROWDB_S3_EC_DATA")?.unwrap_or(small.ec_data),
        ec_code: configured_usize(access.s3.ec_code, "CROWDB_S3_EC_CODE")?.unwrap_or(small.ec_code),
        large: S3LargeWriteSettings {
            mirror_copies: access.s3.large_mirror_copies,
            max_chunk_size: configured_u64(access.s3.max_chunk_size, "CROWDB_S3_MAX_CHUNK_SIZE")?,
            memory_budget_bytes: access.s3.large_memory_budget_bytes,
            prefetch_strips_per_chunk: access.s3.large_prefetch_strips_per_chunk,
            known_member_bytes: access.s3.large_known_member_bytes,
            prefetch_max_strips_per_batch: access.s3.large_prefetch_max_strips_per_batch,
            parallel_strip_writes: access.s3.large_parallel_strip_writes,
            held_buffers: access.s3.large_held_buffers,
            chunk_preparation_depth: access.s3.large_chunk_preparation_depth,
        },
    }
    .policies()?)
}

#[cfg(feature = "s3")]
async fn issue_user(args: &[String], access: &AccessConfig) -> Result<(), Box<dyn std::error::Error>> {
    let command = args.first().ok_or("missing S3 user command")?;
    let user = args
        .get(1)
        .filter(|value| !value.is_empty())
        .ok_or("usage: crowdb-access-server issue-user|ensure-user|lookup-user USER")?;
    if args.len() != 2 {
        return Err("usage: crowdb-access-server issue-user|ensure-user|lookup-user USER".into());
    }
    let secrets =
        crowdb_access_server::config::AccessSecrets::load(access.common.credentials_file.as_deref())?;
    let master_key = MasterKey::from_hex(secrets.required("CROWDB_S3_MASTER_KEY")?)?;
    let cipher = Arc::new(CredentialCipher::new(&master_key));
    let seeds = if access.common.management_seeds.is_empty() {
        management_seeds()?
    } else {
        access.common.management_seeds.clone()
    };
    let control = Arc::new(PaxosKvClient::new(KvConfig::new(seeds)));
    let authority = CredentialAuthority::new(control, cipher);
    let token = match command.as_str() {
        "ensure-user" => authority.ensure_user(user.as_bytes()).await?,
        "lookup-user" => authority
            .lookup_user(user.as_bytes())
            .await?
            .ok_or("S3 user does not exist")?,
        _ => authority.issue_user(user.as_bytes()).await?,
    };
    println!("AWS_ACCESS_KEY_ID={}", token.access_key_id);
    println!("AWS_SECRET_ACCESS_KEY={}", token.secret_key);
    Ok(())
}

#[cfg(feature = "s3")]
async fn refresh_credentials(
    authority: &CredentialAuthority,
    cache: &CredentialCache,
) -> Result<(), Box<dyn std::error::Error>> {
    let credentials = authority.load_credentials().await?;
    let refreshed_at = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    cache.install(credentials, refreshed_at)?;
    Ok(())
}

#[cfg(feature = "s3")]
fn management_seeds() -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let seeds = required_env("CROWDB_MANAGEMENT_SEEDS")?
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .collect::<Vec<_>>();
    if seeds.is_empty() {
        return Err("CROWDB_MANAGEMENT_SEEDS must contain at least one endpoint".into());
    }
    Ok(seeds)
}

#[cfg(feature = "s3")]
fn optional_usize(name: &str) -> Result<Option<usize>, Box<dyn std::error::Error>> {
    std::env::var(name)
        .ok()
        .map(|value| {
            value
                .parse::<usize>()
                .map_err(|error| format!("{name} is invalid: {error}").into())
        })
        .transpose()
}

#[cfg(feature = "s3")]
fn configured_usize(
    configured: Option<usize>,
    env_name: &str,
) -> Result<Option<usize>, Box<dyn std::error::Error>> {
    match configured {
        Some(value) => Ok(Some(value)),
        None => optional_usize(env_name),
    }
}

#[cfg(feature = "s3")]
fn configured_u64(
    configured: Option<u64>,
    env_name: &str,
) -> Result<Option<u64>, Box<dyn std::error::Error>> {
    match configured {
        Some(value) => Ok(Some(value)),
        None => {
            optional_usize(env_name).map(|value| value.map(|value| u64::try_from(value).unwrap_or(u64::MAX)))
        }
    }
}

#[cfg(feature = "s3")]
fn required_env(name: &str) -> Result<String, Box<dyn std::error::Error>> {
    std::env::var(name).map_err(|_| format!("{name} is required when S3 is enabled").into())
}

#[cfg(feature = "s3")]
fn configured_s3_operations(
    storage: S3StorageClients,
    config: S3ServiceConfig,
    metrics: Arc<S3Metrics>,
    secrets: &crowdb_access_server::config::AccessSecrets,
) -> Result<
    (
        Arc<ProductionS3Operations>,
        Option<crowdb_access_server::s3::ObjectInspector>,
    ),
    Box<dyn std::error::Error>,
> {
    let inspector = crowdb_access_server::s3::ObjectInspector::from_credentials(
        secrets,
        Arc::clone(&storage.metadata),
        config.tenant.clone(),
        config.continuation_key.clone(),
    )
    .map_err(|error| format!("S3 object inspection configuration failed: {error}"))?;
    let operations = ProductionS3Operations::new(storage, config)
        .map_err(|_| "invalid S3 service configuration")?
        .with_metrics(metrics);
    Ok((Arc::new(operations), inspector))
}
