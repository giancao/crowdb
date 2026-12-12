// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Read-only chunk queries through the shared operations behind the Web console.

use std::process::ExitCode;
use std::sync::Arc;

use clap::Subcommand;
use crowdb_chunkdb_client::ChunkdbRpcTransport;
use crowdb_console_shared::ops::chunk::{
    self as chunk_ops, ChunkDetail, ChunkListPage, ChunkListRequest, ChunkQueryError, HashSlotAnswer,
    HashSlotParams, HashSlotRequest, PxgroupChunkPage, PxgroupChunkRequest,
};
use crowdb_protocol::chunkdb::rpc::{Chunk, ChunkState, ChunkType, Strip};
use crowdb_protocol::common::ChunkId;
use crowdb_protocol::DiskIdExt;

use crate::commands::authority_context;
use crate::Cli;

#[derive(Subcommand, Debug, Clone)]
pub(crate) enum ChunkVerb {
    /// List chunks across the live `ChunkDB` owners, or the chunk records of one Paxos group.
    List {
        /// Only chunks whose ID starts with these hex digits.
        #[arg(long, default_value = "")]
        prefix: String,
        /// Only chunks of this protocol type.
        #[arg(long)]
        chunk_type: Option<i32>,
        /// Continue after this chunk ID.
        #[arg(long)]
        after: Option<String>,
        /// Window size, 1–256 (default 100).
        #[arg(long)]
        limit: Option<u32>,
        /// List the chunk records stored in this Paxos store; requires --group.
        #[arg(long)]
        store: Option<u64>,
        /// List the chunk records stored in this Paxos group; requires --store.
        #[arg(long)]
        group: Option<u64>,
        /// Continue after this key token of a group listing.
        #[arg(long)]
        start_after: Option<String>,
        /// Print the Web console's JSON instead of text.
        #[arg(long)]
        json: bool,
    },
    /// Show one chunk's layout and the disk placements.
    Get {
        /// Chunk ID, 32 hex digits.
        chunk_id: String,
        /// Print the Web console's JSON instead of text.
        #[arg(long)]
        json: bool,
    },
    /// Show hash slot ownership of the service or storage layer.
    HashSlots {
        /// `service` (hash slot to `ChunkDB`) or `storage` (hash slot to Paxos group).
        #[arg(long)]
        layer: String,
        /// Serving `ChunkDB` instance whose hash slots to list.
        #[arg(long)]
        instance_id: Option<u64>,
        /// Storage store whose hash slots to list; requires --group.
        #[arg(long)]
        store: Option<u64>,
        /// Ordinary storage group whose hash slots to list.
        #[arg(long)]
        group: Option<u64>,
        /// Continue after this hash slot.
        #[arg(long)]
        after: Option<u16>,
        /// Refuse the answer unless the map still has this generation.
        #[arg(long)]
        generation: Option<u64>,
        /// Window size, 1–100 (default 32).
        #[arg(long)]
        limit: Option<usize>,
        /// `bitmap` lists the owner of all 1024 hash slots.
        #[arg(long)]
        view: Option<String>,
        /// Print the Web console's JSON instead of text.
        #[arg(long)]
        json: bool,
    },
}

enum Query {
    Owners(ChunkListRequest),
    Group(PxgroupChunkRequest),
    Get(ChunkId),
    HashSlots(HashSlotRequest),
}

impl ChunkVerb {
    /// The reason the arguments cannot form a query, found before any cluster access.
    pub(crate) fn usage_error(&self) -> Option<String> {
        self.query().err()
    }

    fn json(&self) -> bool {
        match self {
            Self::List { json, .. } | Self::Get { json, .. } | Self::HashSlots { json, .. } => *json,
        }
    }

    fn query(&self) -> Result<Query, String> {
        let message = |error: ChunkQueryError| error.to_string();
        match self {
            Self::List {
                prefix,
                chunk_type,
                after,
                limit,
                store,
                group,
                start_after,
                ..
            } => match (store, group) {
                (Some(store), Some(group)) => {
                    if !prefix.is_empty() || after.is_some() {
                        return Err("--prefix and --after list the owners; use --start-after with --store and --group".into());
                    }
                    PxgroupChunkRequest::new(*store, *group, start_after.as_deref(), *limit, *chunk_type)
                        .map(Query::Group)
                        .map_err(message)
                }
                (None, None) => {
                    if start_after.is_some() {
                        return Err("--start-after needs --store and --group".into());
                    }
                    ChunkListRequest::new(prefix, *chunk_type, after.as_deref(), *limit)
                        .map(Query::Owners)
                        .map_err(message)
                }
                _ => Err("give --store and --group together".into()),
            },
            Self::Get { chunk_id, .. } => chunk_ops::parse_chunk_id(chunk_id)
                .map(Query::Get)
                .map_err(message),
            Self::HashSlots {
                layer,
                instance_id,
                store,
                group,
                after,
                generation,
                limit,
                view,
                ..
            } => HashSlotRequest::new(&HashSlotParams {
                layer,
                instance_id: *instance_id,
                store_id: *store,
                group_id: *group,
                after: *after,
                generation: *generation,
                limit: *limit,
                view: view.as_deref(),
            })
            .map(Query::HashSlots)
            .map_err(message),
        }
    }
}

pub(crate) async fn run_chunk_verb(cli: &Cli, verb: ChunkVerb) -> ExitCode {
    let query = match verb.query() {
        Ok(query) => query,
        Err(usage) => {
            eprintln!("error: {usage}");
            return ExitCode::from(1);
        }
    };
    let json = verb.json();
    let ctx = match authority_context(cli).await {
        Ok(ctx) => ctx,
        Err(code) => return code,
    };
    let result = match query {
        Query::Owners(request) => {
            let transport = Arc::new(ChunkdbRpcTransport::new());
            let outcome = chunk_ops::list_chunks(&ctx, &transport, &request)
                .await
                .map(|page| print_owner_page(&page, json));
            transport.shutdown();
            outcome
        }
        Query::Group(request) => chunk_ops::list_pxgroup_chunks(&ctx, &request)
            .await
            .map(|page| print_group_page(&page, json)),
        Query::Get(chunk_id) => {
            let transport = Arc::new(ChunkdbRpcTransport::new());
            let outcome = chunk_ops::chunk_detail(
                &ctx,
                &transport,
                crowdb_common::config::default_route_refresh_interval_ms(),
                chunk_id,
            )
            .await
            .map(|detail| print_detail(&detail, json));
            transport.shutdown();
            outcome
        }
        Query::HashSlots(request) => chunk_ops::hash_slots(&ctx, &request)
            .await
            .map(|answer| print_hash_slots(&answer, json)),
    };
    match result {
        Ok(code) => code,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(if matches!(error, ChunkQueryError::Invalid(_)) {
                1
            } else {
                2
            })
        }
    }
}

fn print_json(value: &serde_json::Value) {
    println!(
        "{}",
        serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string())
    );
}

fn type_name(kind: i32) -> String {
    ChunkType::try_from(kind).map_or_else(|()| format!("type-{kind}"), |kind| format!("{kind:?}"))
}

fn state_name(state: i32) -> String {
    ChunkState::try_from(state).map_or_else(|()| format!("state-{state}"), |state| format!("{state:?}"))
}

fn chunk_line(chunk: &Chunk) -> String {
    format!(
        "{}  {}  {}  strips={}  capacity={} KiB  sealed={} KiB",
        chunk.id.map_or_else(|| "-".into(), chunk_ops::chunk_id_text),
        type_name(chunk.chunk_type),
        state_name(chunk.state),
        chunk.strips.len(),
        chunk.capacity,
        chunk.sealed_length,
    )
}

fn print_owner_page(page: &ChunkListPage, json: bool) -> ExitCode {
    if json {
        print_json(&page.to_json());
    } else {
        for listed in &page.chunks {
            println!("{}  owner={}", chunk_line(&listed.chunk), listed.owner);
        }
        println!(
            "scanned {}, owners {}, next {}",
            page.scanned,
            page.owners,
            page.next.as_deref().unwrap_or("-")
        );
        for failure in &page.failures {
            println!(
                "failure owner {}: {}",
                failure.owner.as_deref().unwrap_or("-"),
                failure.error
            );
        }
    }
    if page.failures.is_empty() {
        ExitCode::SUCCESS
    } else {
        eprintln!(
            "error: the list is partial; {} owner(s) could not answer",
            page.failures.len()
        );
        ExitCode::from(2)
    }
}

fn print_group_page(page: &PxgroupChunkPage, json: bool) -> ExitCode {
    if json {
        print_json(&page.to_json());
        return ExitCode::SUCCESS;
    }
    for item in &page.items {
        match &item.metadata {
            Some(chunk) => println!("{}", chunk_line(chunk)),
            None => println!("{}  (undecodable record, key {})", item.chunk_id, item.key_hex),
        }
    }
    println!(
        "store {} group {}: {} chunk record(s), truncated {}, next start-after {}",
        page.store_id,
        page.group_id,
        page.items.len(),
        page.truncated,
        page.next_start_after.as_deref().unwrap_or("-")
    );
    ExitCode::SUCCESS
}

fn print_detail(detail: &ChunkDetail, json: bool) -> ExitCode {
    if json {
        print_json(&detail.to_json());
        return ExitCode::SUCCESS;
    }
    let chunk = &detail.chunk;
    println!(
        "chunk {}  {}  {}  capacity {} KiB  sealed {} KiB  acknowledged {} B  revision {}",
        chunk.id.map_or_else(|| "-".into(), chunk_ops::chunk_id_text),
        type_name(chunk.chunk_type),
        state_name(chunk.state),
        chunk.capacity,
        chunk.sealed_length,
        chunk.acknowledged_cursor,
        chunk.modify_ts,
    );
    for strip in &chunk.strips {
        let start = strip.chunk_offset;
        let end = u64::from(start) + u64::from(strip.capacity);
        let (layout, members): (String, Vec<_>) = match &strip.strip {
            Some(Strip::MirrorStrip(mirror)) => (
                "Mirror".into(),
                mirror
                    .segments
                    .iter()
                    .enumerate()
                    .map(|(index, segment)| (format!("Mirror {}", index + 1), segment))
                    .collect(),
            ),
            Some(Strip::EcStrip(ec)) => (
                format!("EC {}+{}", ec.data_num, ec.code_num),
                ec.segments
                    .iter()
                    .enumerate()
                    .map(|(index, segment)| {
                        let data = ec.data_num as usize;
                        let role = if index < data {
                            format!("Data {}", index + 1)
                        } else {
                            format!("Parity {}", index - data + 1)
                        };
                        (role, segment)
                    })
                    .collect(),
            ),
            None => ("unknown".into(), Vec::new()),
        };
        println!(
            "strip {}  {layout}  [{start} KiB, {end} KiB)",
            strip.strip_sequence
        );
        let unit_bytes = u64::from(strip.unit_kb) * 1024;
        for (role, segment) in members {
            let disk = segment
                .disk_id
                .map_or_else(|| "-".into(), |disk| disk.to_display_string());
            let place = detail
                .placements
                .iter()
                .find(|placement| placement.disk_id == disk)
                .map_or_else(String::new, |placement| {
                    format!(
                        "  node {}  disk-group {}",
                        placement.node_id, placement.disk_group_id
                    )
                });
            println!(
                "  {role}  disk {disk}{place}  zone {}  offset {}  length {}",
                segment.zone_index,
                segment.unit_offset.saturating_mul(unit_bytes),
                u64::from(segment.unit_count).saturating_mul(unit_bytes),
            );
        }
    }
    if let Some(error) = &detail.placement_error {
        println!("placement unavailable: {error}");
    }
    ExitCode::SUCCESS
}

/// Contiguous runs of hash slots, written `a-b` or `a`.
fn slot_ranges(slots: &[u16]) -> String {
    let mut ranges: Vec<(u16, u16)> = Vec::new();
    for &slot in slots {
        match ranges.last_mut() {
            Some((_, end)) if *end + 1 == slot => *end = slot,
            _ => ranges.push((slot, slot)),
        }
    }
    ranges
        .iter()
        .map(|(start, end)| {
            if start == end {
                start.to_string()
            } else {
                format!("{start}-{end}")
            }
        })
        .collect::<Vec<_>>()
        .join(",")
}

fn print_hash_slots(answer: &HashSlotAnswer, json: bool) -> ExitCode {
    if json {
        print_json(&answer.to_json());
        return ExitCode::SUCCESS;
    }
    match answer {
        HashSlotAnswer::Owners(owners) => {
            println!(
                "{} layer generation {}: {} hash slots",
                owners.layer.as_str(),
                owners.generation,
                owners.owners.len()
            );
            let mut by_owner: std::collections::BTreeMap<&str, Vec<u16>> = std::collections::BTreeMap::new();
            for (slot, owner) in (0_u16..).zip(&owners.owners) {
                by_owner.entry(owner).or_default().push(slot);
            }
            for (owner, slots) in by_owner {
                println!(
                    "owner {owner}: {} hash slots {}",
                    slots.len(),
                    slot_ranges(&slots)
                );
            }
        }
        HashSlotAnswer::Window(window) => {
            println!(
                "{} layer generation {}: assigned {}, owned {}",
                window.layer.as_str(),
                window.generation,
                window.assigned,
                window.owned_count
            );
            println!("hash slots {}", slot_ranges(&window.hash_slots));
            println!(
                "next {}",
                window.next.map_or_else(|| "-".into(), |next| next.to_string())
            );
        }
    }
    ExitCode::SUCCESS
}
