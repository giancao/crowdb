// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{ownership::process_start, TestResult};
use std::time::{Duration, Instant};

fn exits_within(pid: u32, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        // A zombie has exited; `kill -0` would still report it.
        if process_start(pid).is_none() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    false
}

/// SIGTERM `pid` and wait for it to exit, so its ports and files are free
/// for reuse; SIGKILL it after `timeout`. Returns whether it ended without
/// being killed.
pub fn stop(pid: u32, timeout: Duration) -> TestResult<bool> {
    let signal = |name: &str| {
        std::process::Command::new("kill")
            .arg(name)
            .arg(pid.to_string())
            .status()
    };
    // The signal fails only for a process that is already gone.
    if !signal("-TERM")?.success() || exits_within(pid, timeout) {
        return Ok(true);
    }
    let _ = signal("-KILL");
    exits_within(pid, Duration::from_secs(2));
    Ok(false)
}
