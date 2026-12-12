// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The console takes its configuration from a file. Its command line names
//! that file and says where the log goes.

use std::process::{Command, Output};

fn run(arguments: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_crowdb-web"))
        .args(arguments)
        .output()
        .expect("the console binary runs")
}

fn refused(text: &str) -> String {
    let directory = crowdb_test_harness::test_dirs::tempdir_in_test_data("web-command-line");
    let config = directory.path().join("web.toml");
    std::fs::write(&config, text).unwrap();
    let output = run(&["--config", config.to_str().unwrap()]);
    assert_eq!(output.status.code(), Some(1), "{text:?} starts no console");
    String::from_utf8_lossy(&output.stderr).into_owned()
}

#[test]
fn the_command_line_sets_no_configuration_value() {
    let missing = run(&[]);
    let stderr = String::from_utf8_lossy(&missing.stderr);
    assert!(
        missing.status.code() == Some(2) && stderr.contains("--config"),
        "the configuration file is required: {stderr}"
    );
    for argument in ["--bind", "--port", "--runtime-dir", "--ui-root", "--node-monitor"] {
        let output = run(&["--config", "/nonexistent/web.toml", argument, "1"]);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.code() == Some(2) && stderr.contains("unexpected argument"),
            "{argument} is no longer an argument: {stderr}"
        );
    }
}

#[test]
fn the_configuration_file_is_checked_before_the_console_starts() {
    let absent = run(&["--config", "/nonexistent/web.toml"]);
    assert_eq!(absent.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&absent.stderr).contains("failed to load configuration"));

    assert!(refused("[server]\nport = 7135\n").contains("server.node_monitor is required"));
    assert!(
        refused("[server]\nport = 0\nnode_monitor = \"http://127.0.0.1:9095\"\n")
            .contains("server.port must be > 0")
    );
    for delay in ["0", "-1", "2147483648"] {
        let config = format!(
            "[server]\nnode_monitor = \"http://127.0.0.1:9095\"\n[browser]\ntopology_poll_ms = {delay}\n"
        );
        let message = refused(&config);
        assert!(
            message.contains("browser polling intervals") || message.contains("failed to load configuration")
        );
    }
    // A misspelled key is an error, not a silently ignored setting.
    assert!(refused("[server]\nnode_monitr = \"http://127.0.0.1:9095\"\n")
        .contains("failed to load configuration"));
}
