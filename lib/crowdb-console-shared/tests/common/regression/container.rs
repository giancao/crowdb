// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! A measured service is the entrypoint of a container of the node image. It
//! runs as the owner of the mounted fixture directory on the host network, so
//! its process, files and listeners are observed and signalled on the host.

use super::TestResult;
use std::{
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::Stdio,
    sync::OnceLock,
    time::Duration,
};
use tokio::{
    process::{Child, Command},
    time::Instant,
};

/// Label of every container one fixture starts; its value is the mounted directory.
const LABEL: &str = "crowdb.measurement";

/// What a container takes from the fixture's environment. `ASAN_OPTIONS`
/// directs the reports of a sanitizer image's servers.
const PASSED_ENVIRONMENT: [&str; 4] = [
    "TOKIO_WORKER_THREADS",
    "RUST_LOG",
    "RUST_BACKTRACE",
    "ASAN_OPTIONS",
];

/// Where the node image keeps the program `name`.
pub fn program(name: &str) -> PathBuf {
    Path::new("/opt/crowdb/bin").join(name)
}

struct Settings {
    image: String,
    /// The host directory every service path lies under; containers see it at the same path.
    mount: PathBuf,
}

static SETTINGS: OnceLock<Settings> = OnceLock::new();

/// Run the services in the node image `CROWDB_REGRESSION_IMAGE` names, with
/// the fixture's own directory `root` mounted.
pub fn configure(root: &Path) -> TestResult<()> {
    let image = std::env::var("CROWDB_REGRESSION_IMAGE")
        .ok()
        .filter(|image| !image.is_empty())
        .ok_or("set CROWDB_REGRESSION_IMAGE to the node image the services run in")?;
    if !root.is_absolute() {
        return Err(format!(
            "the fixture directory {} must be absolute to be mounted",
            root.display()
        )
        .into());
    }
    let settings = Settings {
        image,
        mount: root.to_owned(),
    };
    SETTINGS
        .set(settings)
        .map_err(|_| "the node image of this fixture is already selected".into())
}

fn allowed_cpus() -> Option<String> {
    std::fs::read_to_string("/proc/self/status")
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
        .map(|list| list.trim().to_owned())
}

pub struct TestContainer {
    client: Child,
    name: String,
    /// The host PID of the program.
    pub pid: u32,
}

impl TestContainer {
    /// Run `program` of the node image in `workdir` with `arguments`,
    /// appending what it prints to `output`.
    pub async fn start(
        program: &Path,
        workdir: &Path,
        arguments: &[String],
        output: &Path,
    ) -> TestResult<Self> {
        let Settings { image, mount } = SETTINGS
            .get()
            .ok_or("the fixture has not selected a node image")?;
        if !workdir.starts_with(mount) {
            return Err(format!(
                "{} lies outside the mounted directory {}",
                workdir.display(),
                mount.display()
            )
            .into());
        }
        let owner = std::fs::metadata(mount)?;
        let name = format!("crowdb-measurement-{}", uuid::Uuid::new_v4().simple());
        let output = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(output)?;
        let mut command = Command::new("docker");
        command
            .args(["run", "--rm", "--network", "host", "--name", &name])
            .args(["--security-opt", "seccomp=unconfined"])
            .arg("--user")
            .arg(format!("{}:{}", owner.uid(), owner.gid()))
            .arg("--label")
            .arg(format!("{LABEL}={}", mount.display()))
            .arg("--volume")
            .arg(format!("{0}:{0}", mount.display()))
            .arg("--workdir")
            .arg(workdir);
        if let Some(cpus) = allowed_cpus() {
            command.args(["--cpuset-cpus", &cpus]);
        }
        for variable in PASSED_ENVIRONMENT {
            if let Ok(value) = std::env::var(variable) {
                command.arg("--env").arg(format!("{variable}={value}"));
            }
        }
        command
            .arg("--entrypoint")
            .arg(program)
            .arg(image)
            .args(arguments)
            .current_dir(workdir)
            .stdout(Stdio::from(output.try_clone()?))
            .stderr(Stdio::from(output))
            .kill_on_drop(false);
        let mut container = Self {
            client: command.spawn()?,
            name,
            pid: 0,
        };
        container.pid = container.program_pid().await?;
        Ok(container)
    }

    /// The host PID of the program, once it runs.
    async fn program_pid(&mut self) -> TestResult<u32> {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let inspected = Command::new("docker")
                .args(["inspect", "--format", "{{.State.Pid}}", &self.name])
                .output()
                .await?;
            if inspected.status.success() {
                if let Ok(pid) = String::from_utf8_lossy(&inspected.stdout).trim().parse::<u32>() {
                    if pid != 0 {
                        return Ok(pid);
                    }
                }
            }
            if let Some(status) = self.client.try_wait()? {
                return Err(format!(
                    "container {} exited before its program started: {status}",
                    self.name
                )
                .into());
            }
            if Instant::now() >= deadline {
                return Err(format!("container {} did not start within 30 s", self.name).into());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Wait until `url` answers, failing as soon as the program exits.
    /// `log` is what the program printed.
    pub async fn ready(&mut self, url: &str, log: &Path, timeout: Duration, service: &str) -> TestResult<()> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(2))
            .build()?;
        let url = if url.ends_with("/ready") {
            url.to_owned()
        } else {
            format!("{url}/health")
        };
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            self.running(service, log)?;
            if client
                .get(&url)
                .send()
                .await
                .is_ok_and(|response| response.status().is_success())
            {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Err(format!(
            "{service} at {url} did not become healthy within {timeout:?} (pid={})\n--- log tail ---\n{}",
            self.pid,
            tail(log)
        )
        .into())
    }

    /// Fails when the program has exited.
    pub fn running(&mut self, service: &str, log: &Path) -> TestResult<()> {
        match self.client.try_wait()? {
            Some(status) => Err(format!(
                "{service} exited before readiness (pid={}, status={status})\n--- log tail ---\n{}",
                self.pid,
                tail(log)
            )
            .into()),
            None => Ok(()),
        }
    }

    /// Leave the program running. Its client stays owned by a task, so the
    /// exited client does not remain a zombie of the fixture.
    pub fn detach(mut self) -> u32 {
        tokio::spawn(async move {
            let _ = self.client.wait().await;
        });
        self.pid
    }
}

fn tail(log: &Path) -> String {
    let text = std::fs::read_to_string(log).unwrap_or_default();
    let lines: Vec<_> = text.lines().collect();
    lines[lines.len().saturating_sub(20)..].join("\n")
}

/// Remove every container of this fixture that still exists.
pub fn remove_all() -> TestResult<()> {
    let Some(settings) = SETTINGS.get() else {
        return Ok(());
    };
    let filter = format!("label={LABEL}={}", settings.mount.display());
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let listed = std::process::Command::new("docker")
            .args(["ps", "--all", "--quiet", "--filter", &filter])
            .output()?;
        if !listed.status.success() {
            return Err(format!(
                "list fixture containers: {}",
                String::from_utf8_lossy(&listed.stderr)
            )
            .into());
        }
        let containers = String::from_utf8_lossy(&listed.stdout);
        let containers: Vec<_> = containers.split_whitespace().collect();
        if containers.is_empty() {
            return Ok(());
        }
        if std::time::Instant::now() >= deadline {
            return Err(format!("fixture containers survived removal: {containers:?}").into());
        }
        // A container that `--rm` is already removing fails here and is gone from the next listing.
        let _ = std::process::Command::new("docker")
            .args(["rm", "--force"])
            .args(&containers)
            .output();
        std::thread::sleep(Duration::from_millis(100));
    }
}
