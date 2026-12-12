// Copyright 2026-present Gian <crow.db@outlook.com>.

//! CLI e2e for cluster observation: `cluster status` and `cluster
//! topology` through a system-group endpoint against a real
//! `crowdb-paxos-kv-server` with the system group initialized.

mod common;

use std::{fs, process::Command};

use common::direct::{crowdb_cli_bin, tempdir};

#[test]
fn non_benchmark_command_does_not_create_log_directory() {
    let cli = crowdb_cli_bin();
    if !cli.exists() {
        eprintln!("skipping: crowdb-cli binary not built ({})", cli.display());
        return;
    }
    let root = tempdir("cli-output-prefix");
    let config = root.join("missing-console.toml");
    let output = Command::new(cli)
        .current_dir(&root)
        .env("CROWDB_RUNTIME_ROOT", root.join(".crowdb-runtime"))
        .env("CROWDB_CLI_STATE", config)
        .args(["cluster", "status", "--timeout", "1"])
        .output()
        .expect("run crowdb-cli");
    assert!(!output.status.success());
    assert!(!root.join(".crowdb-runtime/artifacts/cli").exists());
    let _ = fs::remove_dir_all(root);
}

#[test]
fn benchmark_replaces_its_previous_log_directory() {
    let cli = crowdb_cli_bin();
    if !cli.exists() {
        eprintln!("skipping: crowdb-cli binary not built ({})", cli.display());
        return;
    }
    for iteration in 0..2 {
        let root = tempdir(&format!("bench-latest-log-{iteration}"));
        let log_dir = root.join(".crowdb-runtime/artifacts/cli/bench-s3");
        fs::create_dir_all(&log_dir).expect("create old benchmark log dir");
        fs::write(log_dir.join("old-run.marker"), b"old").expect("write old marker");

        let output = Command::new(&cli)
            .current_dir(&root)
            .env("CROWDB_RUNTIME_ROOT", root.join(".crowdb-runtime"))
            .env_remove("CROWDB_CLUSTER")
            .args(["bench", "s3", "write", "--operations", "1"])
            .output()
            .expect("run benchmark against closed port");
        assert!(!output.status.success());
        assert!(log_dir.is_dir());
        assert!(!log_dir.join("old-run.marker").exists());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("log dir:"), "stderr={stderr}");
        let _ = fs::remove_dir_all(root);
    }
}

#[test]
fn retired_storage_process_commands_are_absent_and_measurements_remain() {
    let cli = crowdb_cli_bin();
    for arguments in [vec!["chunk", "diskdb", "--help"], vec!["bench", "rpc", "--help"]] {
        let output = Command::new(&cli).args(&arguments).output().unwrap();
        assert_eq!(output.status.code(), Some(2), "{arguments:?}: {output:?}");
        assert!(String::from_utf8_lossy(&output.stderr).contains("unrecognized subcommand"));
    }
    // `chunk` now holds only the read-only queries.
    let output = Command::new(&cli).args(["chunk", "--help"]).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let help = String::from_utf8_lossy(&output.stdout);
    let commands: Vec<_> = help
        .lines()
        .skip_while(|line| *line != "Commands:")
        .skip(1)
        .take_while(|line| !line.is_empty())
        .filter_map(|line| line.split_whitespace().next())
        .collect();
    assert_eq!(commands, ["list", "get", "hash-slots", "help"], "{help}");
    for family in ["paxos-kv", "diskdb", "chunkdb", "chunkio", "s3"] {
        let output = Command::new(&cli)
            .args(["bench", family, "--help"])
            .output()
            .unwrap();
        assert!(output.status.success(), "{family}: {output:?}");
    }
}

const DISK: &str = "0000000000000001-0000000000000002";

/// Arguments of `cluster disk` that are wrong, each with what is said of it.
fn wrong_disk_arguments() -> Vec<(&'static str, &'static str)> {
    vec![
        ("add --group 3 --file", "--node is required"),
        ("add --node 7 --file", "--group is required"),
        ("add --node 7 --group 3", "one of --file and --device"),
        (
            "add --node 7 --group 3 --file --device /dev/sdb",
            "one of --file and --device",
        ),
        ("add --node 7 --group 3 --file --capacity 1000", "--capacity"),
        ("add --node 7 --group 3 --file --initialize", "belong to --device"),
        (
            "add --node 7 --group 3 --file --operation not-a-uuid",
            "--operation",
        ),
        (
            "add --node 7 --group 3 --device /dev/sdb --initialize",
            "--resource is required",
        ),
        (
            "add --node 7 --group 3 --device /dev/sdb --resource device:1",
            "--initialize is required",
        ),
        (
            "add --node 7 --group 3 --device /dev/sdb --resource device:1 --initialize --media tape",
            "--media",
        ),
        (
            "add --node 7 --group 3 --device /dev/sdb --resource device:1 --initialize --sparse",
            "belong to --file",
        ),
        ("candidates", "--node is required"),
        ("status", "--node with --operation, or --disk"),
        (
            "status --operation 12345678-1234-4234-8234-123456789abc",
            "--node is required",
        ),
        ("status --disk 1-2", "--disk"),
        ("offline --revision 4", "--disk is required"),
        (
            "offline --disk 0000000000000001-0000000000000002",
            "--revision is required",
        ),
        (
            "offline --disk 0000000000000001-0000000000000002 --revision 04",
            "--revision",
        ),
        (
            "online --disk 0000000000000001-0000000000000002 --revision 0",
            "--revision",
        ),
        // A removal moves no data: it is not carried out without --yes.
        (
            "remove --disk 0000000000000001-0000000000000002 --revision 4",
            "Confirm with --yes",
        ),
        (
            "re-add --disk 0000000000000001-0000000000000002",
            "--removal-operation is required",
        ),
    ]
}

/// Run `cluster disk` with `arguments` where no cluster is selected.
fn disk_command(root: &std::path::Path, arguments: &[&str]) -> (Option<i32>, String) {
    let output = Command::new(crowdb_cli_bin())
        .current_dir(root)
        .env("CROWDB_RUNTIME_ROOT", root.join(".crowdb-runtime"))
        .env_remove("CROWDB_CLUSTER")
        .args(["cluster", "disk"])
        .args(arguments)
        .output()
        .expect("run crowdb-cli");
    (
        output.status.code(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

/// `cluster disk` says what is wrong with its arguments and exits 1
/// before it looks for a cluster: nothing is asked of one.
#[test]
fn disk_commands_reject_wrong_arguments_before_a_cluster_is_asked() {
    let root = tempdir("cli-disk-arguments");
    for (arguments, said) in wrong_disk_arguments() {
        let words: Vec<&str> = arguments.split(' ').collect();
        let (code, stderr) = disk_command(&root, &words);
        assert_eq!(code, Some(1), "{arguments}: {stderr}");
        assert!(stderr.contains(said), "{arguments}: {stderr}");
    }
    // The commands that wrote a disk record directly are gone.
    for arguments in [
        vec!["add", "--id", DISK, "--rack", "1", "--node", "7", "--group", "3"],
        vec!["remove", "--id", DISK],
    ] {
        let (code, stderr) = disk_command(&root, &arguments);
        assert_eq!(code, Some(2), "{arguments:?}: {stderr}");
        assert!(stderr.contains("unexpected argument"), "{stderr}");
    }
    // Arguments that are right reach the cluster, of which none is selected.
    let confirmed = ["remove", "--disk", DISK, "--revision", "4", "--yes"];
    let (code, stderr) = disk_command(&root, &confirmed);
    assert_eq!(code, Some(2), "{stderr}");
    let _ = fs::remove_dir_all(root);
}
