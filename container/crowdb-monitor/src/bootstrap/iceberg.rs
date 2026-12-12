use std::time::Duration;

use serde::Deserialize;
use thiserror::Error;
use tokio::process::Command;
use uuid::Uuid;

use crate::ServerCredentials;

mod command_failure;
mod console;
mod shared_console;

const CAPABILITIES: &str = "0x3fff";
const COMMAND_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Error)]
pub enum IcebergBootstrapError {
    #[error("Iceberg catalog state conflicts: {0}")]
    Conflict(&'static str),
    #[error("Iceberg management command failed: {0}")]
    Command(&'static str),
    #[error("Iceberg management command {action} failed ({status}): {diagnostic}")]
    CommandExit {
        action: String,
        status: String,
        diagnostic: String,
    },
    #[error("Iceberg management process failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("Iceberg bootstrap authority failed: {0}")]
    Authority(#[from] crowdb_paxos_kv_client::Error),
}

#[derive(Deserialize)]
struct CatalogInspection {
    initialized: bool,
    catalog_id: Option<Uuid>,
    display_name: Option<String>,
    activation_epoch: Option<u64>,
    state: Option<String>,
    capability_bits: Option<String>,
    root_operation_id: Option<String>,
}

pub struct IcebergBootstrap;

impl IcebergBootstrap {
    /// Provision the first native Console catalog and reconcile interrupted
    /// activation. Catalogs created elsewhere retain their identity and policy.
    ///
    /// # Errors
    /// Rejects corrupt journals, changed catalog identities and uncertain commands.
    pub async fn ensure_console_catalog(
        root: &std::path::Path,
        program: &std::path::Path,
        seeds: &str,
        credentials: &ServerCredentials,
    ) -> Result<(), IcebergBootstrapError> {
        console::ensure(
            root,
            &ManagementCommand {
                program,
                seeds,
                credentials,
            },
        )
        .await
    }

    /// Share immutable initialization/activation identities across node backends.
    ///
    /// # Errors
    /// Rejects changed local identities, malformed authority and uncertain commands.
    pub async fn ensure_shared_console_catalog(
        root: &std::path::Path,
        program: &std::path::Path,
        seeds: &str,
        credentials: &ServerCredentials,
        kv: &crowdb_paxos_kv_client::PaxosKvClient,
    ) -> Result<(), IcebergBootstrapError> {
        let operations = shared_console::operations(root, kv).await?;
        console::ensure_with_operations(
            root,
            &ManagementCommand {
                program,
                seeds,
                credentials,
            },
            Some(operations),
        )
        .await
    }

    #[cfg(feature = "test-util")]
    /// # Errors
    /// Propagates the production journal and Group-0 reservation errors.
    pub async fn shared_console_operations_for_tests(
        root: &std::path::Path,
        kv: &crowdb_paxos_kv_client::PaxosKvClient,
    ) -> Result<(Uuid, Uuid), IcebergBootstrapError> {
        shared_console::operations(root, kv).await
    }
}

struct ManagementCommand<'a> {
    program: &'a std::path::Path,
    seeds: &'a str,
    credentials: &'a ServerCredentials,
}

impl ManagementCommand<'_> {
    async fn inspect(&self) -> Result<CatalogInspection, IcebergBootstrapError> {
        let output = self.execute(&["inspect"]).await?;
        let body = std::str::from_utf8(&output)
            .map_err(|_| IcebergBootstrapError::Command("inspection output is invalid"))?;
        let mut states = body
            .lines()
            .filter_map(|line| serde_json::from_str::<CatalogInspection>(line).ok());
        let state = states
            .next()
            .ok_or(IcebergBootstrapError::Command("inspection output is absent"))?;
        if states.next().is_some() {
            return Err(IcebergBootstrapError::Command("inspection output is ambiguous"));
        }
        Ok(state)
    }

    async fn execute(&self, arguments: &[&str]) -> Result<Vec<u8>, IcebergBootstrapError> {
        use std::io::Write;
        let directory = self.credentials.directory();
        let mut token = tempfile::NamedTempFile::new_in(directory)?;
        token.write_all(self.credentials.iceberg_manage_token().as_bytes())?;
        let seeds = self
            .seeds
            .split(',')
            .map(|seed| seed.trim().to_owned())
            .collect::<Vec<_>>();
        let config = self
            .credentials
            .access_command_config(&seeds, Some(token.path()))?;
        let output = tokio::time::timeout(
            COMMAND_TIMEOUT,
            Command::new(self.program)
                .arg("iceberg")
                .args(arguments)
                .arg("--config")
                .arg(config.path())
                .kill_on_drop(true)
                .output(),
        )
        .await
        .map_err(|_| IcebergBootstrapError::Command("management command timed out"))??;
        if !output.status.success() {
            return Err(command_failure::describe(arguments, &output, self.credentials));
        }
        Ok(output.stdout)
    }
}
