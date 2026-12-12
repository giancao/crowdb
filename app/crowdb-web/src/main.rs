// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! `crowdb-web` binary entrypoint.

use std::net::SocketAddr;

use clap::Parser;
use crowdb_common::logging::init_file_and_console_logging_split;
use tracing::info;

/// The configuration file is the only source of configuration. The other
/// arguments say where the log goes and how detailed it is.
#[derive(Parser, Debug)]
#[command(name = "crowdb-web")]
struct Args {
    /// Path to the TOML configuration file.
    #[arg(long)]
    config: std::path::PathBuf,

    /// Log directory. Default: ~/.crowdb-paxos-kv/log.
    #[arg(long)]
    log_dir: Option<std::path::PathBuf>,

    /// Log level for both Rust and C++ stacks. Default: "info"
    /// (or derived from `RUST_LOG`).
    #[arg(long)]
    log_level: Option<String>,

    /// Max log file size in MiB before rotation. Default: 30.
    #[arg(long)]
    log_max_file_mb: Option<usize>,

    /// Number of rotated log files to keep. Default: 5.
    #[arg(long)]
    log_max_files: Option<usize>,

    /// Also print logs to console (in addition to file logging).
    #[arg(short = 'l', long)]
    log: bool,

    /// Mirror C++ log lines at this level or above to stderr.
    /// Default: "warn" (mirrors warn+error to stderr).
    #[arg(long)]
    log_stderr: Option<String>,
}

/// What the party that starts the console decides for it. On a node the
/// monitor writes these keys into the generated configuration file.
#[derive(Debug, Default, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
struct WebConfig {
    server: ServerConfig,
    browser: crowdb_web::state::BrowserConfig,
    observation: crowdb_web::state::ObservationConfig,
}

#[derive(Debug, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
struct ServerConfig {
    /// Bind address of the web server.
    bind: String,
    /// Port of the web server.
    port: u16,
    /// Directory of the console's `config.json` and of what it keeps for the node's admission and recovery.
    runtime_dir: Option<std::path::PathBuf>,
    /// Address-based SSH trust store used during node admission.
    ssh_known_hosts: Option<std::path::PathBuf>,
    /// Directory containing this console's private secrets directory. Defaults to `runtime_dir`.
    credential_root: Option<std::path::PathBuf>,
    /// Optional standalone Iceberg reader bearer in a mode-0600 file.
    iceberg_reader_file: Option<std::path::PathBuf>,
    /// Directory containing the built console UI.
    ui_root: Option<std::path::PathBuf>,
    /// Local monitor discovery/handshake endpoint. Required.
    node_monitor: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind: "0.0.0.0".to_owned(),
            port: crowdb_protocol::WEB_BASE,
            runtime_dir: None,
            ui_root: None,
            ssh_known_hosts: None,
            credential_root: None,
            iceberg_reader_file: None,
            node_monitor: String::new(),
        }
    }
}

fn load_config(path: &std::path::Path) -> Result<WebConfig, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|error| format!("failed to load configuration {}: {error}", path.display()))?;
    let config: WebConfig = toml::from_str(&text)
        .map_err(|error| format!("failed to load configuration {}: {error}", path.display()))?;
    if config.server.port == 0 {
        return Err(format!("{}: server.port must be > 0", path.display()));
    }
    if config.server.node_monitor.is_empty() {
        return Err(format!("{}: server.node_monitor is required", path.display()));
    }
    if !config.browser.valid() {
        return Err(format!(
            "{}: browser polling intervals must be 1..=2147483647 ms",
            path.display()
        ));
    }
    Ok(config)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let args = Args::parse();
    let WebConfig {
        server: config,
        observation,
        browser,
    } = load_config(&args.config)?;
    let _log_guards = init_logging(&args)?;

    let addr: SocketAddr = format!("{}:{}", config.bind, config.port).parse()?;
    info!(%addr, "crowdb-web starting");

    let directory = config.runtime_dir.clone().unwrap_or_else(|| {
        crowdb_protocol::port::namespace::runtime_root()
            .join("persistent")
            .join("console")
            .join("default")
    });
    let mut state = crowdb_web::AppState::open(directory)?;
    state.observation = observation;
    state.browser = browser;
    if let Some(path) = config.ssh_known_hosts {
        crowdb_console_shared::ssh::configure_known_hosts(path)?;
    }
    if let Some(root) = config.ui_root {
        state.ui_root = std::sync::Arc::new(root);
    }
    state = state.with_node_monitor(&config.node_monitor)?;
    if let Some(path) = config.credential_root {
        state.credential_root = std::sync::Arc::new(path);
    }
    if let Some(path) = config.iceberg_reader_file {
        let reader = crowdb_common::private_file::read_private_text(&path, 4096)?;
        state = state.with_iceberg_reader(reader.trim_end().into())?;
    }
    tracing::info!(
        servers = state
            .config
            .read()
            .map_err(|error| error.to_string())?
            .servers
            .len(),
        "loaded web startup configuration"
    );
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let _node_observer = crowdb_web::start_node_observer(&state)?;
    let _service_observer = crowdb_web::start_service_observer(&state)?;
    let auto_join = crowdb_web::start_node_auto_join(state.clone());
    let _membership_takeover = crowdb_web::start_membership_takeover(state.clone());
    axum::serve(listener, crowdb_web::router(state)).await?;
    auto_join.abort();
    Ok(())
}

fn init_logging(args: &Args) -> Result<crowdb_common::logging::LogGuards, String> {
    let log_max_file_mb = args
        .log_max_file_mb
        .unwrap_or(crowdb_common::logging::DEFAULT_LOG_MAX_FILE_MB);
    let log_max_files = args
        .log_max_files
        .unwrap_or(crowdb_common::logging::DEFAULT_LOG_MAX_FILES);
    let log_dir = args.log_dir.clone().unwrap_or_else(|| {
        crowdb_protocol::port::namespace::runtime_root()
            .join("persistent")
            .join("console")
            .join("log")
    });
    let guards = if args.log {
        init_file_and_console_logging_split(
            &log_dir,
            "console-web",
            log_max_file_mb,
            log_max_files,
            "info",
            "warn",
        )?
    } else {
        crowdb_common::logging::init_file_logging(
            &log_dir,
            "console-web",
            log_max_file_mb,
            log_max_files,
            "info",
        )?
    };
    let cpp_level = args
        .log_level
        .clone()
        .unwrap_or_else(|| crowdb_common::logging::cpp_level_from_rust_log("info"));
    crowdb_rpc_ffi::init_logging(
        &log_dir.to_string_lossy(),
        &cpp_level,
        log_max_file_mb,
        log_max_files,
        "crowdb-web-rpc",
    );
    let stderr_level = args.log_stderr.as_deref().unwrap_or("warn");
    if stderr_level != "off" {
        crowdb_rpc_ffi::add_log_stderr(stderr_level);
    }
    Ok(guards)
}
