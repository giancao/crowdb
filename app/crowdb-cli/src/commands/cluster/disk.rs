// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! `cluster disk`: the admission and the lifecycle of disks, through the
//! disk operations the Web console calls too. A disk becomes a member of
//! Group 0 only by admission; no command here writes a disk record.

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use clap::{Args, Subcommand};
use crowdb_console_shared::ops::disk::{
    self, candidates,
    device::{self, DeviceOperation, SuppliedDevice},
    file::{self, FileDisk},
    lifecycle::{self, DiskLifecycle},
    Credentials, DiskAccess, DiskError,
};
use crowdb_paxos_kv_client::HardwareClient;
use crowdb_protocol::disk_storage::DiskOnlineState;
use crowdb_protocol::mgmt::node::storage::{
    FilePreparation, FilePreparationPhase, SuppliedPreparationPhase, DEFAULT_FILE_CAPACITY_BYTES,
    DEFAULT_FILE_RESERVE_BYTES,
};
use crowdb_protocol::DiskIdExt;

use crate::commands::authority_context;
use crate::Cli;

/// How the command logs in to the node whose monitor it asks. Without
/// either, `~/.ssh/id_ed25519` and `~/.ssh/id_rsa` are tried.
#[derive(Args, Debug, Clone, Default)]
pub struct SshArgs {
    /// Private key for the SSH login on the node.
    #[arg(long)]
    ssh_key: Option<PathBuf>,
    /// File that holds the SSH password of the node.
    #[arg(long)]
    password_file: Option<PathBuf>,
}

#[derive(Subcommand, Debug, Clone)]
pub enum DiskVerb {
    /// Submit the admission of one disk on a node: `--file` for a file the
    /// monitor creates, `--device` for a device it has discovered.
    Add {
        #[arg(short = 'n', long)]
        node: Option<String>,
        #[arg(short = 'g', long)]
        group: Option<String>,
        /// Have the monitor create a managed file as the device.
        #[arg(long)]
        file: bool,
        /// Capacity of the file in bytes; 16 GiB when omitted.
        #[arg(long)]
        capacity: Option<String>,
        /// Do not allocate the file's blocks ahead.
        #[arg(long)]
        sparse: bool,
        /// Bytes the file leaves free on its filesystem; 1 GiB when omitted.
        #[arg(long)]
        reserve: Option<String>,
        /// Add the discovered device at this path on the node.
        #[arg(long)]
        device: Option<String>,
        /// The resource identity `disk candidates` shows for the device.
        #[arg(long)]
        resource: Option<String>,
        /// Consent to initialize the blank device.
        #[arg(long)]
        initialize: bool,
        /// Media of the device: hdd, ssd, zoned-ssd or smr-hdd.
        #[arg(long)]
        media: Option<String>,
        /// Submit again under this operation, with the same input, after
        /// an outcome that was not known.
        #[arg(long)]
        operation: Option<String>,
        /// Follow the operation for this many seconds, until it is
        /// registered or has failed.
        #[arg(long)]
        wait: Option<u64>,
        #[command(flatten)]
        ssh: SshArgs,
    },
    /// List what can become a disk on a node: discovered devices, and
    /// removed disks that can be added again.
    Candidates {
        #[arg(short = 'n', long)]
        node: Option<String>,
        #[command(flatten)]
        ssh: SshArgs,
    },
    /// Show an operation of a node (`--node` and `--operation`), or the
    /// lifecycle of a disk (`--disk`).
    Status {
        #[arg(short = 'n', long)]
        node: Option<String>,
        #[arg(long)]
        operation: Option<String>,
        #[arg(short = 'd', long)]
        disk: Option<String>,
        #[command(flatten)]
        ssh: SshArgs,
    },
    /// Take a disk Offline at the revision `disk status` shows.
    Offline {
        #[arg(short = 'd', long)]
        disk: Option<String>,
        #[arg(long)]
        revision: Option<String>,
    },
    /// Check the medium of an Offline disk and ask for it to come Online.
    Online {
        #[arg(short = 'd', long)]
        disk: Option<String>,
        #[arg(long)]
        revision: Option<String>,
        /// Follow the request for this many seconds, until it is complete
        /// or has failed.
        #[arg(long)]
        wait: Option<u64>,
        #[command(flatten)]
        ssh: SshArgs,
    },
    /// Remove an Offline disk. No data is moved: data that refers to the
    /// disk may become unavailable. The medium and its record stay.
    Remove {
        #[arg(short = 'd', long)]
        disk: Option<String>,
        #[arg(long)]
        revision: Option<String>,
        /// Confirm the removal.
        #[arg(long)]
        yes: bool,
    },
    /// Add a removed disk again: it returns Offline.
    #[command(name = "re-add")]
    ReAdd {
        #[arg(short = 'd', long)]
        disk: Option<String>,
        /// The removal, as `disk candidates` or `disk status` shows it.
        #[arg(long)]
        removal_operation: Option<String>,
        #[command(flatten)]
        ssh: SshArgs,
    },
    /// List the disks of Group 0.
    List,
}

/// A command as its arguments ask for it, checked: nothing was read yet.
enum Command {
    AddFile {
        node: u64,
        disk: FileDisk,
        wait: Option<u64>,
        ssh: Credentials,
    },
    AddDevice {
        node: u64,
        group: u64,
        operation_id: String,
        path: String,
        resource: String,
        media: Option<i32>,
        wait: Option<u64>,
        ssh: Credentials,
    },
    Candidates {
        node: u64,
        ssh: Credentials,
    },
    OperationStatus {
        node: u64,
        operation: String,
        ssh: Credentials,
    },
    DiskStatus {
        disk: String,
    },
    Offline {
        disk: String,
        revision: u64,
    },
    Online {
        disk: String,
        revision: u64,
        wait: Option<u64>,
        ssh: Credentials,
    },
    Remove {
        disk: String,
        revision: u64,
    },
    ReAdd {
        disk: String,
        removal: String,
        ssh: Credentials,
    },
    List,
}

/// What is wrong with the arguments.
type Usage<T> = Result<T, String>;

fn required(value: Option<String>, flag: &str) -> Usage<String> {
    value.ok_or_else(|| format!("{flag} is required"))
}

fn number(value: &str, flag: &str) -> Usage<u64> {
    value
        .parse()
        .map_err(|_| format!("{flag} must be a non-negative integer, got {value:?}"))
}

fn node_id(node: Option<String>) -> Usage<u64> {
    number(&required(node, "--node")?, "--node")
}

fn disk_id(disk: Option<String>) -> Usage<String> {
    let disk = required(disk, "--disk")?;
    disk::disk_id(&disk).map_err(|error| format!("--disk: {error}"))?;
    Ok(disk)
}

fn revision(revision: Option<String>) -> Usage<u64> {
    disk::revision(&required(revision, "--revision")?).map_err(|error| format!("--revision: {error}"))
}

fn media_type(media: Option<&str>) -> Usage<Option<i32>> {
    use crowdb_protocol::diskdb::rpc::DiskType;
    let media = match media {
        None => return Ok(None),
        Some("hdd") => DiskType::BlockHdd,
        Some("ssd") => DiskType::BlockSsd,
        Some("zoned-ssd") => DiskType::ZoneSsd,
        Some("smr-hdd") => DiskType::SmrHdd,
        Some(other) => {
            return Err(format!(
                "--media must be hdd, ssd, zoned-ssd or smr-hdd, got {other:?}"
            ))
        }
    };
    Ok(Some(media as i32))
}

/// The credentials the command was given. They are used for this command
/// only and are not printed.
fn credentials(ssh: &SshArgs) -> Usage<Credentials> {
    let password = match &ssh.password_file {
        Some(path) => Some(
            std::fs::read_to_string(path)
                .map_err(|error| format!("--password-file {}: {error}", path.display()))?
                .trim_end_matches(['\r', '\n'])
                .to_owned(),
        ),
        None => None,
    };
    Ok(Credentials {
        key: ssh
            .ssh_key
            .as_ref()
            .map(|path| path.to_string_lossy().into_owned()),
        password,
    })
}

impl DiskVerb {
    /// What is wrong with the arguments, if anything is. Nothing is asked
    /// of a cluster to tell.
    pub(crate) fn usage_error(&self) -> Option<String> {
        self.clone().command().err()
    }

    #[allow(clippy::too_many_lines)]
    fn command(self) -> Usage<Command> {
        Ok(match self {
            Self::Add {
                node,
                group,
                file,
                capacity,
                sparse,
                reserve,
                device,
                resource,
                initialize,
                media,
                operation,
                wait,
                ssh,
            } => {
                let node = node_id(node)?;
                let group = number(&required(group, "--group")?, "--group")?;
                if file == device.is_some() {
                    return Err("give one of --file and --device <path>".into());
                }
                let operation_id = match operation {
                    Some(operation) => {
                        disk::operation_id(&operation).map_err(|error| format!("--operation: {error}"))?;
                        operation
                    }
                    None => uuid::Uuid::new_v4().to_string(),
                };
                let ssh = credentials(&ssh)?;
                let Some(path) = device else {
                    if resource.is_some() || initialize || media.is_some() {
                        return Err("--resource, --initialize and --media belong to --device".into());
                    }
                    let disk = FileDisk {
                        operation_id,
                        disk_group_id: group,
                        capacity_bytes: match &capacity {
                            Some(capacity) => number(capacity, "--capacity")?,
                            None => DEFAULT_FILE_CAPACITY_BYTES,
                        },
                        sparse,
                        reserve_bytes: match &reserve {
                            Some(reserve) => number(reserve, "--reserve")?,
                            None => DEFAULT_FILE_RESERVE_BYTES,
                        },
                    };
                    disk.zone_size_bytes()
                        .map_err(|error| format!("--capacity: {error}"))?;
                    return Ok(Command::AddFile {
                        node,
                        disk,
                        wait,
                        ssh,
                    });
                };
                if capacity.is_some() || sparse || reserve.is_some() {
                    return Err("--capacity, --sparse and --reserve belong to --file".into());
                }
                let resource = required(resource, "--resource")?;
                if !initialize {
                    return Err(
                        "--initialize is required: the device is initialized as a blank medium".into(),
                    );
                }
                Command::AddDevice {
                    node,
                    group,
                    operation_id,
                    path,
                    resource,
                    media: media_type(media.as_deref())?,
                    wait,
                    ssh,
                }
            }
            Self::Candidates { node, ssh } => Command::Candidates {
                node: node_id(node)?,
                ssh: credentials(&ssh)?,
            },
            Self::Status {
                node,
                operation,
                disk,
                ssh,
            } => match (disk, operation) {
                (Some(disk), None) => Command::DiskStatus {
                    disk: disk_id(Some(disk))?,
                },
                (None, Some(operation)) => {
                    disk::operation_id(&operation).map_err(|error| format!("--operation: {error}"))?;
                    Command::OperationStatus {
                        node: node_id(node)?,
                        operation,
                        ssh: credentials(&ssh)?,
                    }
                }
                _ => return Err("give --node with --operation, or --disk".into()),
            },
            Self::Offline { disk, revision: at } => Command::Offline {
                disk: disk_id(disk)?,
                revision: revision(at)?,
            },
            Self::Online {
                disk,
                revision: at,
                wait,
                ssh,
            } => Command::Online {
                disk: disk_id(disk)?,
                revision: revision(at)?,
                wait,
                ssh: credentials(&ssh)?,
            },
            Self::Remove {
                disk,
                revision: at,
                yes,
            } => {
                let (disk, revision) = (disk_id(disk)?, revision(at)?);
                if !yes {
                    return Err(
                        "disk remove moves no data: data that refers to the disk may become unavailable. \
                         Confirm with --yes"
                            .into(),
                    );
                }
                Command::Remove { disk, revision }
            }
            Self::ReAdd {
                disk,
                removal_operation,
                ssh,
            } => {
                let disk = disk_id(disk)?;
                let removal = required(removal_operation, "--removal-operation")?;
                lifecycle::removal_operation(&removal)
                    .map_err(|error| format!("--removal-operation: {error}"))?;
                Command::ReAdd {
                    disk,
                    removal,
                    ssh: credentials(&ssh)?,
                }
            }
            Self::List => Command::List,
        })
    }
}

/// A command that ends without its result: the exit status, said already.
type Ended<T> = Result<T, ExitCode>;

/// Say why the cluster did not do what was asked. An input it found
/// invalid is a usage error; an outcome that is not known says how to go on.
fn refused(what: &str, error: &DiskError) -> ExitCode {
    eprintln!("error: {what}: {error}");
    match error {
        DiskError::Invalid(_) => ExitCode::from(1),
        DiskError::Unconfirmed(_) => {
            eprintln!(
                "the node or Group 0 was not reached or did not answer: look at `cluster disk status` before \
                 a retry with the same operation or revision"
            );
            ExitCode::from(2)
        }
        _ => ExitCode::from(2),
    }
}

/// Group 0 of the selected cluster.
async fn hardware(cli: &Cli) -> Ended<HardwareClient> {
    let ctx = authority_context(cli).await?;
    Ok(HardwareClient::from_shared(ctx.sysmd().shared_kv()))
}

/// What the command brings to an operation that asks a node's monitor.
async fn access(cli: &Cli, credentials: Credentials) -> Ended<DiskAccess> {
    let hardware = hardware(cli).await?;
    let cluster_id = cli
        .target
        .as_ref()
        .map(|target| target.identity.cluster_id.clone())
        .ok_or_else(|| ExitCode::from(2))?;
    Ok(DiskAccess {
        hardware,
        cluster_id,
        credentials,
    })
}

/// The name a phase or a state has on the wire.
fn named<T: serde::Serialize>(value: &T) -> String {
    serde_json::to_value(value)
        .ok()
        .and_then(|value| value.as_str().map(str::to_owned))
        .unwrap_or_else(|| "unknown".into())
}

/// `line` with the error an operation reports, if it reports one.
fn with_error(line: String, error: Option<&String>) -> String {
    match error {
        Some(error) => format!("{line} ({error})"),
        None => line,
    }
}

fn file_line(node: u64, operation: &FilePreparation) -> String {
    let line = format!(
        "operation {} node {node} file {}: {}",
        operation.request.operation_id,
        operation.path,
        named(&operation.phase)
    );
    with_error(line, operation.error.as_ref())
}

fn device_line(operation: &DeviceOperation) -> String {
    let line = format!(
        "operation {} node {} disk {} device {}: {}",
        operation.operation_id,
        operation.node_id,
        operation.disk_id,
        operation.medium.path,
        named(&operation.phase)
    );
    with_error(line, operation.error.as_ref())
}

/// How an operation that is followed stands: whether it is at rest, and
/// whether it succeeded.
enum Standing {
    Going,
    Done,
    Failed,
}

/// Print `line` and end the command when the operation is at rest, or
/// when `deadline` has passed; otherwise wait for the next look.
async fn followed(
    line: String,
    standing: Standing,
    deadline: Instant,
    last: &mut String,
) -> Option<ExitCode> {
    match standing {
        Standing::Done => {
            println!("{line}");
            return Some(ExitCode::SUCCESS);
        }
        Standing::Failed => {
            eprintln!("error: {line}");
            return Some(ExitCode::from(2));
        }
        Standing::Going => {}
    }
    if Instant::now() >= deadline {
        eprintln!("error: {line}: not at rest when --wait ran out");
        return Some(ExitCode::from(2));
    }
    if *last != line {
        eprintln!("{line}");
        *last = line;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    None
}

/// Follow a file operation until it is registered or has failed.
async fn follow_file(
    access: &DiskAccess,
    node: u64,
    accepted: FilePreparation,
    wait: Option<u64>,
) -> Ended<ExitCode> {
    let Some(wait) = wait else {
        println!("{}", file_line(node, &accepted));
        return Ok(ExitCode::SUCCESS);
    };
    let deadline = Instant::now() + Duration::from_secs(wait);
    let mut last = String::new();
    let mut current = accepted;
    loop {
        let standing = match current.phase {
            FilePreparationPhase::Registered => Standing::Done,
            FilePreparationPhase::Failed => Standing::Failed,
            _ => Standing::Going,
        };
        if let Some(ended) = followed(file_line(node, &current), standing, deadline, &mut last).await {
            return Ok(ended);
        }
        current = file::status(access, node, &current.request.operation_id)
            .await
            .map_err(|error| refused("disk status", &error))?;
    }
}

/// Follow a device operation until it is registered or has failed.
async fn follow_device(
    access: &DiskAccess,
    node: u64,
    accepted: DeviceOperation,
    wait: Option<u64>,
) -> Ended<ExitCode> {
    let Some(wait) = wait else {
        println!("{}", device_line(&accepted));
        return Ok(ExitCode::SUCCESS);
    };
    let deadline = Instant::now() + Duration::from_secs(wait);
    let mut last = String::new();
    let mut current = accepted;
    loop {
        let standing = match current.phase {
            SuppliedPreparationPhase::Registered => Standing::Done,
            SuppliedPreparationPhase::Failed => Standing::Failed,
            _ => Standing::Going,
        };
        if let Some(ended) = followed(device_line(&current), standing, deadline, &mut last).await {
            return Ok(ended);
        }
        let operation = current.operation_id.clone();
        current = device::status(access, node, &operation)
            .await
            .map_err(|error| refused("disk status", &error))?
            .ok_or_else(|| {
                eprintln!("error: disk status: node {node} holds no operation {operation}");
                ExitCode::from(2)
            })?;
    }
}

async fn list_candidates(access: &DiskAccess, node: u64) -> Ended<ExitCode> {
    let found = candidates::candidates(access, node)
        .await
        .map_err(|error| refused("disk candidates", &error))?;
    for device in &found.devices {
        let size = device
            .capacity_bytes
            .map_or_else(|| "-".into(), |bytes| bytes.to_string());
        let resource = device.resource_identity.as_deref().unwrap_or("-");
        let state = match (&device.error, device.supplied) {
            (Some(error), _) => format!("cannot be added: {error}"),
            (None, true) => "can be added".into(),
            (None, false) => "cannot be added: not a supplied medium".into(),
        };
        println!(
            "device\tnode {node}\t{}\t{size} bytes\tresource {resource}\t{state}",
            device.path
        );
    }
    for removed in &found.removed {
        println!(
            "removed\tnode {node}\tgroup {}\tdisk {}\t{}\tcan be added again",
            removed.disk_group_id, removed.disk_id, removed.container_path
        );
    }
    if found.devices.is_empty() && found.removed.is_empty() && found.errors.is_empty() {
        println!("node {node} has no candidates");
    }
    // A read that failed is no empty list: what is printed is what is known.
    for error in &found.errors {
        eprintln!("error: disk candidates: {error}");
    }
    Ok(if found.errors.is_empty() {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(2)
    })
}

fn lifecycle_lines(key: &crowdb_protocol::key::DiskKey, state: &DiskLifecycle) -> Vec<String> {
    let standing = match (state.removed, state.offline) {
        (true, _) => "removed",
        (false, true) => "offline",
        (false, false) => "registered",
    };
    let first = format!(
        "disk {} node {} group {}: {standing}",
        state.disk_id, key.node_id, key.disk_group_id
    );
    let first = match &state.disk_revision {
        Some(revision) => format!("{first} revision {revision}"),
        None => first,
    };
    let mut lines = vec![first];
    if state.removed {
        if let Some(operation) = &state.operation_id {
            lines.push(format!("removal operation {operation}"));
        }
    }
    for condition in &state.remove_conditions {
        lines.push(format!("before removal: {condition}"));
    }
    if let Some(online) = &state.online {
        let line = format!(
            "online operation {}: {}",
            online.operation_id,
            named(&online.state)
        );
        lines.push(with_error(line, online.error.as_ref()));
    }
    lines
}

/// The operation `operation` of `node`, which is of one of the two kinds.
async fn operation_status(access: &DiskAccess, node: u64, operation: &str) -> Ended<ExitCode> {
    let of_device = device::status(access, node, operation)
        .await
        .map_err(|error| refused("disk status", &error))?;
    if let Some(found) = of_device {
        println!("{}", device_line(&found));
        return Ok(ExitCode::SUCCESS);
    }
    let found = file::status(access, node, operation)
        .await
        .map_err(|error| refused("disk status", &error))?;
    println!("{}", file_line(node, &found));
    Ok(ExitCode::SUCCESS)
}

/// Where Group 0 holds the disk a command names.
async fn located(hardware: &HardwareClient, what: &str, disk: &str) -> Ended<crowdb_protocol::key::DiskKey> {
    disk::disk_key_of(hardware, disk)
        .await
        .map_err(|error| refused(what, &error))
}

async fn online(access: &DiskAccess, disk: &str, revision: u64, wait: Option<u64>) -> Ended<ExitCode> {
    let key = located(&access.hardware, "disk online", disk).await?;
    let accepted = lifecycle::online(access, &key, revision)
        .await
        .map_err(|error| refused("disk online", &error))?;
    let line = |state: DiskOnlineState, error: Option<&String>| {
        let line = format!(
            "disk {disk} node {} group {}: online operation {} {}",
            key.node_id,
            key.disk_group_id,
            accepted.operation_id,
            named(&state)
        );
        with_error(line, error)
    };
    let Some(wait) = wait else {
        println!("{}", line(accepted.state, accepted.error.as_ref()));
        return Ok(ExitCode::SUCCESS);
    };
    let deadline = Instant::now() + Duration::from_secs(wait);
    let mut last = String::new();
    let (mut state, mut error) = (accepted.state, accepted.error.clone());
    loop {
        let standing = match state {
            DiskOnlineState::Complete => Standing::Done,
            DiskOnlineState::Failed => Standing::Failed,
            DiskOnlineState::Pending => Standing::Going,
        };
        if let Some(ended) = followed(line(state, error.as_ref()), standing, deadline, &mut last).await {
            return Ok(ended);
        }
        let observed = lifecycle::observe(&access.hardware, &key)
            .await
            .map_err(|error| refused("disk status", &error))?;
        if let Some(current) = observed
            .online
            .filter(|current| current.operation_id == accepted.operation_id)
        {
            (state, error) = (current.state, current.error);
        }
    }
}

async fn list(cli: &Cli) -> Ended<ExitCode> {
    let ctx = authority_context(cli).await?;
    let mut disks = ctx.sysmd().list_all_disks().await.map_err(|error| {
        eprintln!("error: {error}");
        ExitCode::from(2)
    })?;
    disks.sort_unstable_by_key(|disk| {
        (
            disk.rack_id,
            disk.node_id,
            disk.disk_group_id,
            disk.disk_id.high,
            disk.disk_id.low,
        )
    });
    for disk in disks {
        println!(
            "{}\t{}\t{}\t{}",
            disk.rack_id,
            disk.node_id,
            disk.disk_group_id,
            disk.disk_id.to_display_string()
        );
    }
    Ok(ExitCode::SUCCESS)
}

async fn run(cli: &Cli, command: Command) -> Ended<ExitCode> {
    match command {
        Command::AddFile {
            node,
            disk,
            wait,
            ssh,
        } => {
            let access = access(cli, ssh).await?;
            // Said before it is submitted: an outcome that is not known is
            // retried under this identity.
            println!("operation {}", disk.operation_id);
            let accepted = file::add(&access, node, &disk)
                .await
                .map_err(|error| refused("disk add", &error))?;
            follow_file(&access, node, accepted, wait).await
        }
        Command::AddDevice {
            node,
            group,
            operation_id,
            path,
            resource,
            media,
            wait,
            ssh,
        } => {
            let access = access(cli, ssh).await?;
            let medium = device::reviewed_medium(&access, node, &path, &resource, media)
                .await
                .map_err(|error| refused("disk add", &error))?;
            let device = SuppliedDevice {
                operation_id,
                disk_group_id: group,
                medium,
            };
            println!("operation {}", device.operation_id);
            let accepted = device::add(&access, node, &device)
                .await
                .map_err(|error| refused("disk add", &error))?;
            follow_device(&access, node, accepted, wait).await
        }
        Command::Candidates { node, ssh } => list_candidates(&access(cli, ssh).await?, node).await,
        Command::OperationStatus { node, operation, ssh } => {
            operation_status(&access(cli, ssh).await?, node, &operation).await
        }
        Command::DiskStatus { disk } => {
            let hardware = hardware(cli).await?;
            let key = located(&hardware, "disk status", &disk).await?;
            let state = lifecycle::observe(&hardware, &key)
                .await
                .map_err(|error| refused("disk status", &error))?;
            for line in lifecycle_lines(&key, &state) {
                println!("{line}");
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Offline { disk, revision } => {
            let hardware = hardware(cli).await?;
            let key = located(&hardware, "disk offline", &disk).await?;
            let state = lifecycle::offline(&hardware, &key, revision)
                .await
                .map_err(|error| refused("disk offline", &error))?;
            for line in lifecycle_lines(&key, &state) {
                println!("{line}");
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Online {
            disk,
            revision,
            wait,
            ssh,
        } => online(&access(cli, ssh).await?, &disk, revision, wait).await,
        Command::Remove { disk, revision } => {
            let hardware = hardware(cli).await?;
            let key = located(&hardware, "disk remove", &disk).await?;
            let removal = lifecycle::remove(&hardware, &key, revision)
                .await
                .map_err(|error| refused("disk remove", &error))?;
            println!(
                "disk {} node {} group {}: removed at revision {}",
                removal.disk_id, key.node_id, key.disk_group_id, removal.offline_revision
            );
            println!("removal operation {}", removal.operation_id);
            Ok(ExitCode::SUCCESS)
        }
        Command::ReAdd { disk, removal, ssh } => {
            let access = access(cli, ssh).await?;
            let key = located(&access.hardware, "disk re-add", &disk).await?;
            let readded = lifecycle::readd(&access, &key, &removal)
                .await
                .map_err(|error| refused("disk re-add", &error))?;
            for line in lifecycle_lines(&key, &readded.state) {
                println!("{line}");
            }
            println!("re-add operation {}", readded.operation_id);
            Ok(ExitCode::SUCCESS)
        }
        Command::List => list(cli).await,
    }
}

pub async fn run_disk_verb(cli: &Cli, verb: DiskVerb) -> ExitCode {
    let command = match verb.command() {
        Ok(command) => command,
        Err(usage) => {
            eprintln!("error: {usage}");
            return ExitCode::from(1);
        }
    };
    match run(cli, command).await {
        Ok(code) | Err(code) => code,
    }
}
