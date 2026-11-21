// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! `crowdb-web` binary entrypoint.

use std::net::SocketAddr;

use clap::Parser;
use crowdb_common::logging::init_file_and_console_logging_split;
use tracing::info;

#[derive(Parser, Debug)]
#[command(name = "crowdb-web")]
struct Args {
    /// Bind address for the web server (default: 0.0.0.0)
    #[arg(long)]
    bind: Option<String>,

    /// Port for the web server (default: 6135)
    #[arg(long, value_parser = clap::value_parser!(u16).range(1..))]
    port: Option<u16>,

    /// Persistent standalone draft and recovery directory for a node container.
    #[arg(long)]
    runtime_dir: Option<std::path::PathBuf>,

    /// Directory containing the built console UI for standalone node mode.
    #[arg(long)]
    ui_root: Option<std::path::PathBuf>,

    /// Local monitor discovery/handshake endpoint.
    #[arg(long)]
    node_monitor: String,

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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let args = Args::parse();
    let _log_guards = init_logging(&args)?;

    let addr = listen_address(&args)?;
    info!(%addr, "crowdb-web starting");

    let directory = args.runtime_dir.clone().unwrap_or_else(|| {
        crowdb_protocol::port::namespace::runtime_root()
            .join("persistent")
            .join("console")
            .join("default")
    });
    let mut state = crowdb_web::AppState::open_standalone(directory)?;
    if let Some(root) = args.ui_root {
        state.ui_root = std::sync::Arc::new(root);
    }
    state = state.with_node_monitor(&args.node_monitor)?;
    if let Ok(token) = std::env::var("CROWDB_ICEBERG_READ_TOKEN") {
        state = state.with_iceberg_reader(token)?;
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

fn listen_address(args: &Args) -> Result<SocketAddr, std::net::AddrParseError> {
    let bind = args.bind.as_deref().unwrap_or("0.0.0.0");
    let port = args.port.unwrap_or(crowdb_protocol::WEB_BASE);
    format!("{bind}:{port}").parse()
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
