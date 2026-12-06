// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Read-only deployment evidence and cgroup v2 resource accounting.
mod memory;
mod native;

/// Check what a server was started with against the benchmark's
/// expectations: the proposal window and coalescing bound, mem-block KV and
/// WAL backends, and the management port of `endpoint`. All of them are keys
/// of the server's configuration file.
fn expect_server_settings(
    args: &PaxosKvArgs,
    config: &std::path::Path,
    endpoint: &reqwest::Url,
) -> Result<(), String> {
    let text = std::fs::read_to_string(config).map_err(|e| format!("{}: {e}", config.display()))?;
    let table: toml::Table = toml::from_str(&text).map_err(|e| format!("{}: {e}", config.display()))?;
    for (expected, key) in [
        (args.expect_window, "max_inflight_proposals"),
        (args.expect_coalesce, "coalesce_max_keys"),
    ] {
        if let Some(expected) = expected {
            let configured = table
                .get("paxos")
                .and_then(|paxos| paxos.get(key))
                .and_then(toml::Value::as_integer);
            if configured != i64::try_from(expected).ok() {
                return Err(format!(
                    "server paxos.{key} is {configured:?}, expected {expected}"
                ));
            }
        }
    }
    let node = table.get("node");
    for key in ["kv_backend", "wal_backend"] {
        if node.and_then(|node| node.get(key)).and_then(toml::Value::as_str) != Some("mem-block") {
            return Err("benchmark requires explicit mem-block KV and WAL backends".into());
        }
    }
    let port = node
        .and_then(|node| node.get("management_port"))
        .and_then(toml::Value::as_integer);
    if port != endpoint.port_or_known_default().map(i64::from) {
        return Err(format!(
            "{}: endpoint port does not match node.management_port",
            config.display()
        ));
    }
    Ok(())
}
use super::args::PaxosKvArgs;
use serde_json::{json, Value};
use std::{
    collections::BTreeSet,
    net::{IpAddr, UdpSocket},
    path::PathBuf,
    time::Duration,
};

pub(super) struct ServerProcess {
    pub evidence: Value,
    cgroup: PathBuf,
}
impl ServerProcess {
    pub fn sample(&self) -> Result<Value, String> {
        let read =
            |name| std::fs::read_to_string(self.cgroup.join(name)).map_err(|e| format!("cgroup {name}: {e}"));
        Ok(json!({"at":chrono::Utc::now(),"cpu_stat":read("cpu.stat")?,
            "memory_current":read("memory.current")?,"memory_peak":read("memory.peak").ok(),
            "memory_events":read("memory.events")?,"cpu_pressure":read("cpu.pressure").ok(),
            "memory_pressure":read("memory.pressure").ok()}))
    }
}

fn memory(node: &ServerProcess) -> Result<(Option<u64>, u64), String> {
    let read = |file| -> Result<String, String> {
        Ok(std::fs::read_to_string(node.cgroup.join(file))
            .map_err(|e| format!("cgroup {file}: {e}"))?
            .trim()
            .to_owned())
    };
    Ok((
        memory::parse_limit(&read("memory.max")?)?,
        read("memory.current")?
            .parse()
            .map_err(|_| "invalid cgroup memory.current")?,
    ))
}

pub(super) fn validate_budget(args: &PaxosKvArgs, nodes: &[ServerProcess]) -> Result<(), String> {
    let payload = args.dataset_bytes().ok_or("dataset size overflow")?;
    for node in nodes {
        let (limit, current) = memory(node)?;
        let Some(limit) = limit else { continue };
        let guard = u128::from(limit) * u128::from(args.memory_guard_percent);
        if args.reuse_dataset {
            if u128::from(current) * 100 >= guard {
                return Err(format!(
                    "{}: memory guard rejected load at {current}/{limit} bytes ({}% limit)",
                    node.evidence["name"], args.memory_guard_percent
                ));
            }
            continue;
        }
        // Startup estimate for replicas' WAL, Tree and working buffers;
        // the runtime guard remains necessary because write amplification is variable.
        if (u128::from(current) + u128::from(payload) * 2) * 100 > guard {
            return Err(format!("{}: dataset {payload} bytes exceeds memory budget: current={current}, limit={limit}; reduce --key-space or --value-size", node.evidence["name"]));
        }
    }
    Ok(())
}

pub(super) async fn memory_guard(nodes: &[ServerProcess], percent: u8) -> String {
    loop {
        for node in nodes {
            match memory(node) {
                Ok((None, _)) => {}
                Ok((Some(limit), current))
                    if u128::from(current) * 100 < u128::from(limit) * u128::from(percent) => {}
                Ok((Some(limit), current)) => {
                    return format!(
                        "{}: memory guard stopped load at {current}/{limit} bytes ({percent}% limit)",
                        node.evidence["name"]
                    )
                }
                Err(error) => return error,
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

pub(super) async fn inspect(args: &PaxosKvArgs) -> Result<Vec<ServerProcess>, String> {
    if !args.server_pids.is_empty() {
        return native::inspect(args);
    }
    if args.containers.len() != 3 || args.containers.iter().collect::<BTreeSet<_>>().len() != 3 {
        return Err("provide three distinct --container names in endpoint order".into());
    }
    let mut result = Vec::new();
    for (name, endpoint) in args.containers.iter().zip(&args.endpoints) {
        if name.starts_with('-') {
            return Err("invalid container name".into());
        }
        let output = tokio::time::timeout(
            Duration::from_secs(10),
            tokio::process::Command::new("docker")
                // Instrument the load client/server, not the Docker Go process.
                .env_remove("LD_PRELOAD")
                .env_remove("ASAN_OPTIONS")
                .args(["inspect", name])
                .kill_on_drop(true)
                .output(),
        )
        .await
        .map_err(|_| "docker inspect timeout")?
        .map_err(|e| e.to_string())?;
        if !output.status.success() {
            return Err(String::from_utf8_lossy(&output.stderr).into_owned());
        }
        let data: Vec<Value> = serde_json::from_slice(&output.stdout).map_err(|e| e.to_string())?;
        let node = data.first().ok_or("container absent")?;
        if node["State"]["Running"] != true || node["HostConfig"]["NetworkMode"] != "host" {
            return Err(format!(
                "{name}: benchmark requires a running host-network container"
            ));
        }
        let cmd = node["Config"]["Cmd"]
            .as_array()
            .ok_or("container has no command")?;
        let flag = |name: &str| cmd.windows(2).find(|v| v[0] == name).and_then(|v| v[1].as_str());
        let config = flag("--config").ok_or("container command names no configuration file")?;
        let source = node["Mounts"]
            .as_array()
            .and_then(|mounts| mounts.iter().find(|mount| mount["Destination"] == config))
            .and_then(|mount| mount["Source"].as_str())
            .ok_or("the container's configuration file is not a host mount")?;
        let origin = reqwest::Url::parse(endpoint).map_err(|e| e.to_string())?;
        expect_server_settings(args, std::path::Path::new(source), &origin)
            .map_err(|error| format!("{name}: {error}"))?;
        let host = origin.host_str().ok_or("management endpoint has no host")?;
        // A RoCE local-loop endpoint uses the address assigned to the local
        // adapter. Validate that address by binding it without sending traffic.
        let local = host == "localhost"
            || host
                .trim_matches(['[', ']'])
                .parse::<IpAddr>()
                .is_ok_and(|ip| !ip.is_unspecified() && UdpSocket::bind((ip, 0)).is_ok());
        if !local {
            return Err("host-network benchmark endpoints must use a local address".into());
        }
        let pid = node["State"]["Pid"].as_u64().ok_or("missing container PID")?;
        let groups = std::fs::read_to_string(format!("/proc/{pid}/cgroup")).map_err(|e| e.to_string())?;
        let path = groups
            .lines()
            .find_map(|l| l.strip_prefix("0::/"))
            .ok_or("cgroup v2 is required")?;
        let cgroup = PathBuf::from("/sys/fs/cgroup").join(path);
        result.push(ServerProcess {
            cgroup,
            evidence: json!({"kind":"container","name":name,"id":node["Id"],"image":node["Image"],
            "image_labels":node["Config"]["Labels"],"command":cmd,
            "pid":pid,"started_at":node["State"]["StartedAt"],"endpoint":endpoint,
            "network":"host","memory_limit":node["HostConfig"]["Memory"],
            "nano_cpus":node["HostConfig"]["NanoCpus"],"cpu_quota":node["HostConfig"]["CpuQuota"],
            "cpu_period":node["HostConfig"]["CpuPeriod"],"cpuset":node["HostConfig"]["CpusetCpus"]}),
        });
    }
    Ok(result)
}
