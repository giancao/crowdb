// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Chunk query arguments are checked before any cluster target is resolved.

use std::process::{Command, Output};

fn run(root: &std::path::Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_crowdb-cli"))
        .env("CROWDB_RUNTIME_ROOT", root)
        .env("CROWDB_CONTAINER_RUNTIME", "/must/not/execute")
        .env_remove("CROWDB_CLUSTER")
        .args(args)
        .output()
        .unwrap()
}

/// Each malformed list or lookup and the message the Web console gives for it.
fn list_usage_errors() -> Vec<(Vec<&'static str>, &'static str)> {
    vec![
        (vec!["chunk", "get", "abc"], "Chunk ID must be 32 hex digits"),
        (
            vec!["chunk", "list", "--after", "0000000000000001"],
            "Chunk ID must be 32 hex digits",
        ),
        (
            vec!["chunk", "list", "--prefix", "not-hex"],
            "Chunk prefix must contain at most 32 hex digits",
        ),
        (
            vec!["chunk", "list", "--limit", "0"],
            "limit must be between 1 and 256",
        ),
        (
            vec!["chunk", "list", "--limit", "257"],
            "limit must be between 1 and 256",
        ),
        (
            vec!["chunk", "list", "--store", "0", "--group", "1", "--limit", "257"],
            "limit must be between 1 and 256",
        ),
        (
            vec!["chunk", "list", "--chunk-type", "0"],
            "chunk_type must be between 1 and 10",
        ),
        (
            vec!["chunk", "list", "--chunk-type", "11"],
            "chunk_type must be between 1 and 10",
        ),
        (
            vec![
                "chunk",
                "list",
                "--store",
                "0",
                "--group",
                "1",
                "--chunk-type",
                "11",
            ],
            "chunk_type must be between 1 and 10",
        ),
        (
            vec!["chunk", "list", "--store", "0"],
            "give --store and --group together",
        ),
        (
            vec!["chunk", "list", "--start-after", "00"],
            "--start-after needs --store and --group",
        ),
        (
            vec![
                "chunk",
                "list",
                "--store",
                "0",
                "--group",
                "1",
                "--after",
                "0000000000000001000000000000000a",
            ],
            "--prefix and --after list the owners",
        ),
    ]
}

/// Each malformed hash slot query and its message.
fn hash_slot_usage_errors() -> Vec<(Vec<&'static str>, &'static str)> {
    vec![
        (
            vec!["chunk", "hash-slots", "--layer", "serving", "--view", "bitmap"],
            "Hash slot layer must be service or storage",
        ),
        (
            vec!["chunk", "hash-slots", "--layer", "service", "--view", "grid"],
            "Unknown hash slot view",
        ),
        (
            vec![
                "chunk",
                "hash-slots",
                "--layer",
                "service",
                "--instance-id",
                "1",
                "--limit",
                "101",
            ],
            "Hash slot limit must be 1–100 and after must be within 0–1023",
        ),
        (
            vec![
                "chunk",
                "hash-slots",
                "--layer",
                "service",
                "--instance-id",
                "1",
                "--after",
                "1024",
            ],
            "Hash slot limit must be 1–100 and after must be within 0–1023",
        ),
        (
            vec!["chunk", "hash-slots", "--layer", "service"],
            "instance_id is required",
        ),
        (
            vec![
                "chunk",
                "hash-slots",
                "--layer",
                "storage",
                "--store",
                "0",
                "--group",
                "0",
            ],
            "An ordinary group_id is required",
        ),
    ]
}

#[test]
fn invalid_chunk_queries_exit_one_before_any_cluster_access() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("cli-chunk-usage");
    for (args, message) in list_usage_errors().into_iter().chain(hash_slot_usage_errors()) {
        let output = run(root.path(), &args);
        assert_eq!(output.status.code(), Some(1), "{args:?}: {output:?}");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains(message), "{args:?}: {error}");
        assert!(output.stdout.is_empty(), "{args:?}: {output:?}");
    }
    assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
}

#[test]
fn a_valid_chunk_query_without_a_cluster_target_exits_two() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("cli-chunk-target");
    for args in [
        vec!["chunk", "list"],
        vec!["chunk", "list", "--store", "0", "--group", "1"],
        vec!["chunk", "get", "0000000000000001000000000000000a"],
        vec![
            "chunk",
            "hash-slots",
            "--layer",
            "storage",
            "--view",
            "bitmap",
            "--json",
        ],
    ] {
        let output = run(root.path(), &args);
        assert_eq!(output.status.code(), Some(2), "{args:?}: {output:?}");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            error.contains("select --cluster or --management-endpoint"),
            "{args:?}: {error}"
        );
    }
}
