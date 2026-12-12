// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

mod validation;

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const PROFILE_VERSION: u32 = 1;

#[derive(Debug, Error)]
pub enum ProfileError {
    #[error("failed to read deployment profile: {0}")]
    Io(#[from] std::io::Error),
    #[error("failed to decode deployment profile: {0}")]
    Decode(#[from] toml::de::Error),
    #[error("invalid deployment profile: {0}")]
    Invalid(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeploymentProfile {
    pub version: u32,
    pub name: String,
    pub display_name: String,
    pub placement_mode: String,
    pub s3_tenant: String,
    pub iceberg_catalog: String,
    /// Interval between authenticated discovery passes for installed members.
    #[serde(default = "default_member_endpoint_refresh_ms")]
    pub member_endpoint_refresh_ms: NonZeroU64,
    pub paths: PathProfile,
    pub logs: LogProfile,
    #[serde(default)]
    pub public_endpoints: Vec<PublicEndpoint>,
    #[serde(default)]
    pub services: Vec<ServiceProfile>,
}

fn default_member_endpoint_refresh_ms() -> NonZeroU64 {
    NonZeroU64::new(10_000).unwrap()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PathProfile {
    pub install_root: PathBuf,
    pub bin_root: PathBuf,
    pub data_root: PathBuf,
    pub run_root: PathBuf,
    pub log_root: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogProfile {
    pub max_file_bytes: u64,
    pub max_files: u16,
    pub mirror_warnings_to_stderr: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicEndpoint {
    pub id: String,
    pub bind: String,
    pub port: u16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ProbeKind {
    Http,
    Tcp,
    RpcPing,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProbeProfile {
    pub kind: ProbeKind,
    pub target: String,
    #[serde(default)]
    pub bearer_env: Option<String>,
    pub timeout_ms: u64,
    pub failure_threshold: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestartProfile {
    pub max_attempts: u32,
    pub backoff_base_ms: u64,
    pub backoff_max_ms: u64,
    #[serde(default = "default_stable_after_ms")]
    pub stable_after_ms: u64,
}

const fn default_stable_after_ms() -> u64 {
    60_000
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServiceProfile {
    pub id: String,
    pub program: PathBuf,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub dependencies: Vec<String>,
    #[serde(default)]
    pub fence_listeners: Vec<String>,
    pub probe: ProbeProfile,
    #[serde(default)]
    pub additional_probes: Vec<ProbeProfile>,
    pub restart: RestartProfile,
}

impl DeploymentProfile {
    /// # Errors
    /// Returns an error when the profile cannot be read, parsed, or validated.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, ProfileError> {
        let body = std::fs::read_to_string(path)?;
        Self::parse(&body)
    }

    /// # Errors
    /// Returns an error when the profile cannot be parsed or validated.
    pub fn parse(body: &str) -> Result<Self, ProfileError> {
        let profile: Self = toml::from_str(body)?;
        profile.validate()?;
        Ok(profile)
    }

    /// # Errors
    /// Returns an error when the profile violates deployment constraints.
    pub fn validate(&self) -> Result<(), ProfileError> {
        validation::validate(self)
    }

    /// Validate the software catalog before node-owned policy and topology effects. A profile names
    /// no topology or media: those tables are unknown fields and fail the decode.
    ///
    /// # Errors
    /// Rejects missing or extra service programs.
    pub fn validate_node_catalog(&self) -> Result<(), ProfileError> {
        self.validate()?;
        let expected = ["kv", "diskdb", "diskio", "chunkdb", "chunk-kv", "access", "web"];
        if self.services.len() != expected.len()
            || self
                .services
                .iter()
                .any(|service| !expected.contains(&service.id.as_str()))
        {
            return Err(ProfileError::Invalid(
                "node profile requires the complete service catalog".into(),
            ));
        }
        Ok(())
    }

    /// # Errors
    /// Returns an error when the profile or its service dependencies are invalid.
    pub fn services_in_start_order(&self) -> Result<Vec<&ServiceProfile>, ProfileError> {
        validation::services_in_start_order(self)
    }
}
