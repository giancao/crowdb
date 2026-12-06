// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use clap::Parser;

/// `CrowDB` server — reference implementation wrapping the `crowdb_paxos_kv` library.
///
/// The configuration file is the only source of configuration. The other
/// arguments say where the log goes and how detailed it is.
#[derive(Parser, Debug)]
#[command(name = "crowdb-paxos-kv-server", about = "CrowDB server daemon")]
pub struct Cli {
    /// Path to the TOML configuration file. Identity, listeners, paths and
    /// backends are the keys of its `[node]` table.
    #[arg(long)]
    pub config: std::path::PathBuf,

    /// Format the configured zero-filled local intervals, then exit.
    #[arg(long)]
    pub format_local_volumes: bool,

    /// Enable console logging (stdout) in addition to file logging.
    #[arg(short = 'l', long)]
    pub log: bool,

    /// Log directory. Default: `<node.root>`/log.
    #[arg(long)]
    pub log_dir: Option<String>,

    /// C++ log level for both tree and rpc stacks. Default: "info"
    /// (or derived from `RUST_LOG`). Valid values: trace, debug, info,
    /// warn, error, off.
    #[arg(long)]
    pub log_level: Option<String>,

    /// Mirror C++ log lines at this level or above to stderr.
    /// Example: `--log-stderr warn` mirrors warn+error to stderr.
    #[arg(long)]
    pub log_stderr: Option<String>,

    /// Max log file size in MiB before rotation. Default: 30.
    #[arg(long, default_value_t = 30)]
    pub log_max_file_mb: usize,

    /// Number of rotated log files to keep. Default: 5.
    #[arg(long, default_value_t = 5)]
    pub log_max_files: usize,
}
