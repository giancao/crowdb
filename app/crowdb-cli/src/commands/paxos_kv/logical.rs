// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! `kv store/group/replica` command handlers — logical plane.

use std::process::ExitCode;

use clap::Subcommand;

use crowdb_console_shared::error::Error;
use crowdb_console_shared::ops::kv_logical::{self, ChangeStep, ProgressLines};
use crowdb_console_shared::ops::OpContext;
use crowdb_paxos_kv_client::membership_ops::submission::{self, Followed};
use crowdb_protocol::kv_membership::{GroupOperation, GroupOperationKind, GroupOperationState};

use crate::commands::authority_context;
use crate::Cli;

// ── store ────────────────────────────────────────────────────────

#[derive(Subcommand, Debug)]
pub enum StoreVerb {
    Add {
        #[arg(short = 'I', long)]
        id: String,
        #[arg(short = 'n', long, value_delimiter = ',')]
        nodes: Vec<String>,
    },
    Remove {
        #[arg(short = 'I', long)]
        id: String,
    },
    List,
}

#[allow(clippy::too_many_lines)]
pub async fn run_store_verb(cli: &Cli, verb: StoreVerb) -> ExitCode {
    match verb {
        StoreVerb::Add { id, nodes } => {
            let store_id: u64 = match id.parse() {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("error: invalid store id: {e}");
                    return ExitCode::from(1);
                }
            };
            let node_ids: Vec<u64> = match nodes.iter().map(|s| s.parse::<u64>()).collect::<Result<_, _>>() {
                Ok(ids) => ids,
                Err(e) => {
                    eprintln!("error: invalid node id: {e}");
                    return ExitCode::from(1);
                }
            };
            let ctx = match authority_context(cli).await {
                Ok(c) => c,
                Err(c) => return c,
            };
            match crowdb_console_shared::ops::kv_logical::add_store(&ctx, store_id, &node_ids).await {
                Ok(hosting) => {
                    println!(
                        "added store {store_id} on nodes: {}",
                        hosting
                            .iter()
                            .map(std::string::ToString::to_string)
                            .collect::<Vec<_>>()
                            .join(", ")
                    );
                    ExitCode::SUCCESS
                }
                Err(e) => {
                    eprintln!("error: add store {store_id}: {e}");
                    ExitCode::from(2)
                }
            }
        }
        StoreVerb::Remove { id } => {
            let store_id: u64 = match id.parse() {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("error: invalid store id: {e}");
                    return ExitCode::from(1);
                }
            };
            let ctx = match authority_context(cli).await {
                Ok(c) => c,
                Err(c) => return c,
            };
            match crowdb_console_shared::ops::kv_logical::remove_store(&ctx, store_id).await {
                Ok(()) => {
                    println!("removed store {store_id}");
                    ExitCode::SUCCESS
                }
                Err(e) => {
                    eprintln!("error: remove store {store_id}: {e}");
                    ExitCode::from(2)
                }
            }
        }
        StoreVerb::List => {
            let ctx = match authority_context(cli).await {
                Ok(c) => c,
                Err(c) => return c,
            };
            match crowdb_console_shared::ops::kv_logical::list_stores(&ctx).await {
                Ok(stores) => {
                    if stores.is_empty() {
                        println!("(no stores)");
                    } else {
                        println!("{:<12}  NODES", "STORE");
                        for s in &stores {
                            println!(
                                "{:<12}  {}",
                                s.store_id,
                                s.node_ids
                                    .iter()
                                    .map(std::string::ToString::to_string)
                                    .collect::<Vec<_>>()
                                    .join(",")
                            );
                        }
                    }
                    ExitCode::SUCCESS
                }
                Err(e) => {
                    eprintln!("error: list stores: {e}");
                    ExitCode::from(2)
                }
            }
        }
    }
}

// ── group ────────────────────────────────────────────────────────

#[derive(Subcommand, Debug)]
pub enum GroupVerb {
    Add {
        #[arg(short = 's', long)]
        store: String,
        #[arg(short = 'g', long)]
        group: String,
        #[arg(short = 'r', long, default_value = "1")]
        replica_id: String,
        #[arg(short = 'n', long, value_delimiter = ',')]
        nodes: Vec<String>,
    },
    Remove {
        #[arg(short = 's', long)]
        store: String,
        #[arg(short = 'g', long)]
        group: String,
    },
    List {
        #[arg(short = 's', long)]
        store: String,
    },
}

#[allow(clippy::too_many_lines)]
pub async fn run_group_verb(cli: &Cli, verb: GroupVerb) -> ExitCode {
    match verb {
        GroupVerb::Add {
            store,
            group,
            replica_id,
            nodes,
        } => {
            let store_id: u64 = match store.parse() {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("error: invalid store id: {e}");
                    return ExitCode::from(1);
                }
            };
            let group_id: u64 = match group.parse() {
                Ok(g) => g,
                Err(e) => {
                    eprintln!("error: invalid group id: {e}");
                    return ExitCode::from(1);
                }
            };
            let replica_id: u64 = match replica_id.parse() {
                Ok(r) => r,
                Err(e) => {
                    eprintln!("error: invalid replica id: {e}");
                    return ExitCode::from(1);
                }
            };
            let node_ids: Vec<u64> = match nodes.iter().map(|s| s.parse::<u64>()).collect::<Result<_, _>>() {
                Ok(ids) => ids,
                Err(e) => {
                    eprintln!("error: invalid node id: {e}");
                    return ExitCode::from(1);
                }
            };
            let ctx = match authority_context(cli).await {
                Ok(c) => c,
                Err(c) => return c,
            };
            match crowdb_console_shared::ops::kv_logical::add_group(
                &ctx, store_id, group_id, replica_id, &node_ids,
            )
            .await
            {
                Ok(()) => {
                    println!("added group {group_id} in store {store_id}");
                    ExitCode::SUCCESS
                }
                Err(e) => {
                    eprintln!("error: add group: {e}");
                    ExitCode::from(2)
                }
            }
        }
        GroupVerb::Remove { store, group } => {
            let store_id: u64 = match store.parse() {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("error: invalid store id: {e}");
                    return ExitCode::from(1);
                }
            };
            let group_id: u64 = match group.parse() {
                Ok(g) => g,
                Err(e) => {
                    eprintln!("error: invalid group id: {e}");
                    return ExitCode::from(1);
                }
            };
            let ctx = match authority_context(cli).await {
                Ok(c) => c,
                Err(c) => return c,
            };
            match crowdb_console_shared::ops::kv_logical::remove_group(&ctx, store_id, group_id).await {
                Ok(()) => {
                    println!("removed group {group_id} in store {store_id}");
                    ExitCode::SUCCESS
                }
                Err(e) => {
                    eprintln!("error: remove group: {e}");
                    ExitCode::from(2)
                }
            }
        }
        GroupVerb::List { store } => {
            let store_id: u64 = match store.parse() {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("error: invalid store id: {e}");
                    return ExitCode::from(1);
                }
            };
            let ctx = match authority_context(cli).await {
                Ok(c) => c,
                Err(c) => return c,
            };
            match crowdb_console_shared::ops::kv_logical::list_groups(&ctx, store_id).await {
                Ok(groups) => {
                    if groups.is_empty() {
                        println!("(no groups in store {store_id})");
                    } else {
                        println!("{:<12}", "GROUP");
                        for g in &groups {
                            println!("{}", g.group_id);
                        }
                    }
                    ExitCode::SUCCESS
                }
                Err(e) => {
                    eprintln!("error: list groups: {e}");
                    ExitCode::from(2)
                }
            }
        }
    }
}

// ── replica ──────────────────────────────────────────────────────

#[derive(Subcommand, Debug)]
pub enum ReplicaVerb {
    /// Inspect or select a Local Tree root on exactly one replica.
    Roots {
        #[arg(short = 's', long)]
        store: u64,
        #[arg(short = 'g', long)]
        group: u64,
        #[arg(short = 'r', long)]
        replica: u64,
        #[command(subcommand)]
        operation: RootVerb,
    },
    /// Add a replica to a group on a node. The addition is recorded in
    /// Group 0, whose leader carries it out; the command follows it.
    Add {
        #[arg(short = 's', long)]
        store: String,
        #[arg(short = 'g', long)]
        group: String,
        #[arg(short = 'n', long)]
        node: String,
    },
    /// Remove a replica from a group, as `add`.
    Remove {
        #[arg(short = 's', long)]
        store: String,
        #[arg(short = 'g', long)]
        group: String,
        #[arg(short = 'r', long)]
        replica_id: String,
        /// Take the member out without its node, which does not answer:
        /// the node is sent no request, and what it holds of the group is
        /// deleted when it answers again. Takes the place of an operation
        /// whose change is recorded and waits for a node.
        #[arg(long)]
        unreachable: bool,
    },
    /// Ask for the membership operation a group has in progress to be
    /// cancelled, and follow it to its end. An operation whose change is
    /// recorded can only be completed.
    Cancel {
        #[arg(short = 's', long)]
        store: String,
        #[arg(short = 'g', long)]
        group: String,
    },
    /// Have the stopped membership operation of a group tried again, and
    /// follow it.
    Retry {
        #[arg(short = 's', long)]
        store: String,
        #[arg(short = 'g', long)]
        group: String,
    },
}

fn parse_id(value: &str, what: &str) -> Result<u64, ExitCode> {
    value.parse().map_err(|error| {
        eprintln!("error: invalid {what} id: {error}");
        ExitCode::from(1)
    })
}

/// Group 0 records no operation for its own members: the command carries
/// their change out itself.
const fn by_this_command(store_id: u64, group_id: u64) -> bool {
    store_id == 0 && group_id == 0
}

#[derive(Subcommand, Debug)]
pub enum RootVerb {
    /// List retained root sequences, applied slots and commit times.
    List,
    /// Validate the selected root's metadata, pages and overflow graph.
    Check { sequence: u64 },
    /// Publish the selected root and restart this replica from its journal.
    SetLatest { sequence: u64 },
}

pub async fn run_replica_verb(cli: &Cli, verb: ReplicaVerb) -> ExitCode {
    match replica_verb(cli, verb).await {
        Ok(code) | Err(code) => code,
    }
}

async fn replica_verb(cli: &Cli, verb: ReplicaVerb) -> Result<ExitCode, ExitCode> {
    match verb {
        ReplicaVerb::Roots {
            store,
            group,
            replica,
            operation,
        } => run_roots(cli, store, group, replica, operation).await,
        ReplicaVerb::Add { store, group, node } => {
            let store_id = parse_id(&store, "store")?;
            let group_id = parse_id(&group, "group")?;
            let node_id = parse_id(&node, "node")?;
            let ctx = authority_context(cli).await?;
            if !by_this_command(store_id, group_id) {
                let kind = GroupOperationKind::AddReplica { node_id };
                return Ok(submit_and_follow(&ctx, "add replica", store_id, group_id, kind).await);
            }
            let progress = progress_to_stderr();
            let added = async {
                let plan = kv_logical::plan_add_replica(&ctx, store_id, group_id, node_id).await?;
                kv_logical::run_add_replica(&ctx, &plan, &progress).await
            };
            Ok(match added.await {
                Ok(new_rid) => {
                    println!("added replica {new_rid} to group {group_id} in store {store_id}");
                    ExitCode::SUCCESS
                }
                Err(e) => {
                    eprintln!("error: add replica: {e}");
                    ExitCode::from(2)
                }
            })
        }
        ReplicaVerb::Remove {
            store,
            group,
            replica_id,
            unreachable,
        } => {
            remove_replica_command(
                cli,
                parse_id(&store, "store")?,
                parse_id(&group, "group")?,
                parse_id(&replica_id, "replica")?,
                unreachable,
            )
            .await
        }
        ReplicaVerb::Cancel { store, group } => {
            let store_id = parse_id(&store, "store")?;
            let group_id = parse_id(&group, "group")?;
            let ctx = authority_context(cli).await?;
            Ok(cancel_and_follow(&ctx, store_id, group_id).await)
        }
        ReplicaVerb::Retry { store, group } => {
            let store_id = parse_id(&store, "store")?;
            let group_id = parse_id(&group, "group")?;
            let ctx = authority_context(cli).await?;
            let again = ctx.membership_ops().operations().retry(store_id, group_id).await;
            let id = match again {
                Ok(again) => again.record().id,
                Err(e) => {
                    eprintln!("error: retry: {e}");
                    return Ok(ExitCode::from(2));
                }
            };
            Ok(report(
                "retry",
                store_id,
                group_id,
                follow(&ctx, store_id, group_id, id).await,
            ))
        }
    }
}

async fn remove_replica_command(
    cli: &Cli,
    store_id: u64,
    group_id: u64,
    rid: u64,
    unreachable: bool,
) -> Result<ExitCode, ExitCode> {
    if unreachable && by_this_command(store_id, group_id) {
        eprintln!(
            "error: remove replica: a member of Group 0 is not removed without its node: \
                     Group 0 changes its own members by hand"
        );
        return Ok(ExitCode::from(2));
    }
    let ctx = if unreachable {
        crate::commands::unreachable_member_context(cli).await?
    } else {
        authority_context(cli).await?
    };
    let replicas = ctx
        .sysmd()
        .list_replicas_in_group(store_id, group_id)
        .await
        .map_err(|error| {
            eprintln!("error: read membership of group {group_id} in store {store_id}: {error}");
            ExitCode::from(2)
        })?;
    let last = matches!(replicas.as_slice(), [member] if member.replica_id == rid);
    if replicas.iter().any(|r| r.replica_id == rid && r.voting) {
        let remaining = replicas
            .iter()
            .filter(|r| r.voting && r.replica_id != rid)
            .count();
        if matches!(remaining, 1 | 2) {
            let noun = if remaining == 1 { "voter" } else { "voters" };
            eprintln!("After removal: {remaining} {noun} remaining. Tolerated voter failures: 0.");
        }
    }
    let kind = GroupOperationKind::RemoveReplica {
        replica_id: rid,
        unreachable,
    };
    if unreachable || (!by_this_command(store_id, group_id) && !last) {
        return Ok(submit_and_follow(&ctx, "remove replica", store_id, group_id, kind).await);
    }
    // Group 0, and the last replica of a group, whose removal
    // deletes the group: neither is a recorded operation.
    let progress = progress_to_stderr();
    let removed = if by_this_command(store_id, group_id) {
        kv_logical::remove_replica_reporting(&ctx, store_id, group_id, rid, &progress).await
    } else {
        kv_logical::remove_last_replica(&ctx, store_id, group_id, rid).await
    };
    Ok(match removed {
        Ok(()) => {
            println!("removed replica {rid} from group {group_id} in store {store_id}");
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("error: remove replica: {e}");
            ExitCode::from(2)
        }
    })
}

/// Ask for the operation of the group to be cancelled and follow it to
/// its end.
async fn cancel_and_follow(ctx: &OpContext, store_id: u64, group_id: u64) -> ExitCode {
    let asked = ctx.membership_ops().operations().cancel(store_id, group_id).await;
    let id = match asked {
        Ok(asked) => asked.record().id,
        Err(e) => {
            eprintln!("error: cancel: {e}");
            return ExitCode::from(2);
        }
    };
    eprintln!("asked for operation {id} of group {group_id} in store {store_id} to be cancelled");
    match follow(ctx, store_id, group_id, id).await {
        Ok(rested) if rested.state == GroupOperationState::Cancelled => {
            println!("cancelled operation {id} of group {group_id} in store {store_id}");
            ExitCode::SUCCESS
        }
        // Its executor recorded the change before it saw the request.
        Ok(rested) => {
            let said = submission::outcome(&rested).unwrap_or_else(|said| said);
            eprintln!("error: cancel: operation {id} was not cancelled: {said}");
            ExitCode::from(2)
        }
        Err(e) => {
            eprintln!("error: cancel: {e}");
            ExitCode::from(2)
        }
    }
}

/// Record `kind` as the operation of the group and follow it until it is
/// at rest. A group that already has this operation in progress is not
/// given another: the command follows the one it has.
async fn submit_and_follow(
    ctx: &OpContext,
    what: &str,
    store_id: u64,
    group_id: u64,
    kind: GroupOperationKind,
) -> ExitCode {
    let ops = ctx.membership_ops();
    let id = match submission::in_progress(&ops, store_id, group_id).await {
        Ok(Some(current)) if current.kind == kind => {
            eprintln!(
                "operation {} of group {group_id} in store {store_id} is in progress: following it",
                current.id
            );
            current.id
        }
        Ok(_) => match submission::submit(&ops, store_id, group_id, kind).await {
            Ok(submitted) => submitted.id,
            Err(Error::KvClient(conflict @ crowdb_paxos_kv_client::Error::OperationConflict { .. })) => {
                eprintln!("error: {what}: {conflict}");
                return ExitCode::from(2);
            }
            Err(e) => {
                eprintln!("error: {what}: {e}");
                return ExitCode::from(2);
            }
        },
        Err(e) => {
            eprintln!("error: {what}: {e}");
            return ExitCode::from(2);
        }
    };
    report(
        what,
        store_id,
        group_id,
        follow(ctx, store_id, group_id, id).await,
    )
}

/// How often a command that follows an operation reads its record.
const FOLLOW_EVERY: std::time::Duration = std::time::Duration::from_secs(1);

/// Follow operation `id` until it is at rest, writing its progress to
/// stderr. The operation goes on when the command is interrupted.
async fn follow(
    ctx: &OpContext,
    store_id: u64,
    group_id: u64,
    id: u64,
) -> crowdb_console_shared::error::Result<GroupOperation> {
    let mut lines = ProgressLines::new(PROGRESS_REPEAT);
    let ops = ctx.membership_ops();
    submission::follow(&ops, store_id, group_id, id, FOLLOW_EVERY, |seen| {
        let now = std::time::Instant::now();
        let line = match seen {
            Followed::Record(operation) => lines.of_operation(operation, now),
            Followed::Unread(error) => lines.labelled("group 0", &format!("not read: {error}"), now),
        };
        if let Some(line) = line {
            eprintln!("{line}");
        }
    })
    .await
}

/// Report the operation a command followed: what it did on stdout, or
/// where it rests and why on stderr.
fn report(
    what: &str,
    store_id: u64,
    group_id: u64,
    followed: crowdb_console_shared::error::Result<GroupOperation>,
) -> ExitCode {
    let rested = match followed {
        Ok(rested) => rested,
        Err(e) => {
            eprintln!("error: {what}: {e}");
            return ExitCode::from(2);
        }
    };
    match submission::outcome(&rested) {
        Ok(done) => {
            println!("{done}");
            ExitCode::SUCCESS
        }
        Err(said) => {
            eprintln!("error: {what}: {said}");
            if rested.state == GroupOperationState::Stopped {
                eprintln!(
                    "have it tried again with: paxos-kv replica retry --store {store_id} --group {group_id}"
                );
            }
            ExitCode::from(2)
        }
    }
}

/// How often a progress line is shown again while what it waits for does
/// not change.
const PROGRESS_REPEAT: std::time::Duration = std::time::Duration::from_secs(5);

/// A receiver that writes the progress of a membership change to stderr:
/// the result line on stdout stays the only output a script reads.
fn progress_to_stderr() -> impl Fn(ChangeStep, &str) + Send + Sync {
    let lines = std::sync::Mutex::new(ProgressLines::new(PROGRESS_REPEAT));
    move |step, waiting| {
        let line = lines
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .line(step, waiting, std::time::Instant::now());
        if let Some(line) = line {
            eprintln!("{line}");
        }
    }
}

async fn run_roots(
    cli: &Cli,
    store: u64,
    group: u64,
    replica: u64,
    operation: RootVerb,
) -> Result<ExitCode, ExitCode> {
    let ctx = authority_context(cli).await?;
    apply_root_operation(&ctx, store, group, replica, operation)
        .await
        .map_err(|error| {
            eprintln!("store {store} group {group} replica {replica}: {error}");
            ExitCode::from(2)
        })?;
    Ok(ExitCode::SUCCESS)
}

async fn apply_root_operation(
    ctx: &OpContext,
    store: u64,
    group: u64,
    replica: u64,
    operation: RootVerb,
) -> crowdb_console_shared::error::Result<()> {
    let client = kv_logical::replica_root_client(ctx, store, group, replica).await?;
    match operation {
        RootVerb::List => {
            let rows = client.list_local_roots(store, group, replica).await?;
            println!("snapshot_seq\tlast_applied_slot\tcommit_time_ms");
            for row in rows {
                println!(
                    "{}\t{}\t{}",
                    row.snapshot_seq, row.last_applied_slot, row.commit_time_ms
                );
            }
        }
        RootVerb::Check { sequence } => {
            client.check_local_root(store, group, replica, sequence).await?;
            println!("root {sequence} is healthy");
        }
        RootVerb::SetLatest { sequence } => {
            client
                .set_latest_local_root(store, group, replica, sequence)
                .await?;
            println!("replica {replica} restarted from root {sequence}");
        }
    }
    Ok(())
}
