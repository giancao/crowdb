// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Transport clients used across the console.
//!
//! - `http`: low-level management API on a single `crowdb-paxos-kv-server`.
//!   Used by `crowdb-web` and the CLI to fan out per-node primitives.
//!
//! KV data-plane access used to live here too (`rpc::KvClient`,
//! C6). It's gone: `crowdb-web`'s KV handlers and `crowdb-cli`'s `kv`
//! commands and bench runner all depend on the standalone `crowdb-paxos-kv-client`
//! crate instead for topology
//! discovery, retry, and connection pooling on top of the same generated
//! `crowdb_paxos_kv::rpc` types.

pub mod http;
