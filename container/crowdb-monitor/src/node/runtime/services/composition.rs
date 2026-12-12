// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The configuration a service starts with: its generated file with the
//! node's override for its kind merged in. The generated file of a managed
//! service is the committed configuration of its intent; the monitor
//! generates the files of KV and Web itself.

use super::Result;
use crate::DeploymentProfile;
use crowdb_protocol::mgmt::node::{NodeServiceAction, NodeServiceIntent};
use std::path::PathBuf;

/// `<install_root>/etc/overrides/<kind>.toml`, where the party that starts
/// the container puts the tunables it changes for one kind of service.
pub(in crate::node::runtime) fn override_path(profile: &DeploymentProfile, kind: &str) -> PathBuf {
    profile
        .paths
        .install_root
        .join("etc/overrides")
        .join(format!("{kind}.toml"))
}

/// Merge the override of the intent's kind into the committed configuration.
/// KV starts from the file the monitor generates, not from its intent, and
/// an intent that starts nothing has no configuration to compose.
pub(super) fn compose(profile: &DeploymentProfile, intent: &NodeServiceIntent) -> Result<String> {
    if intent.kind == "kv"
        || !matches!(
            intent.action,
            NodeServiceAction::Start | NodeServiceAction::Restart
        )
    {
        return Ok(intent.configuration.clone());
    }
    if intent.kind == "access" {
        let mut config: toml::Table = toml::from_str(&intent.configuration)?;
        let common = config
            .entry("common")
            .or_insert_with(|| toml::Table::new().into())
            .as_table_mut()
            .ok_or("access common settings must be a table")?;
        for (key, path) in [
            ("log_dir", profile.paths.log_root.join(&intent.service_id)),
            (
                "credentials_file",
                profile.paths.data_root.join("secrets/server.env"),
            ),
        ] {
            if common
                .insert(key.into(), path.to_string_lossy().into_owned().into())
                .is_some()
            {
                return Err(format!("access intent changes node-owned common.{key}").into());
            }
        }
        return compose_generated(profile, "access", &toml::to_string(&config)?);
    }
    compose_generated(profile, &intent.kind, &intent.configuration)
}

/// Merge the node's override for `kind` into a generated configuration.
/// Tables merge key by key and any other value is taken whole. A key the
/// generated file already sets belongs to the node and its deployment, and an
/// override that names one is refused.
pub(in crate::node::runtime) fn compose_generated(
    profile: &DeploymentProfile,
    kind: &str,
    generated: &str,
) -> Result<String> {
    let path = override_path(profile, kind);
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(generated.to_owned());
        }
        Err(error) => return Err(format!("service override {}: {error}", path.display()).into()),
    };
    let overrides: toml::Table =
        toml::from_str(&text).map_err(|error| format!("service override {}: {error}", path.display()))?;
    let mut composed: toml::Table = toml::from_str(generated)?;
    merge(&mut composed, overrides, &mut Vec::new()).map_err(|key| {
        format!(
            "service override {} changes the generated key {key}",
            path.display()
        )
    })?;
    Ok(toml::to_string(&composed)?)
}

fn merge(
    target: &mut toml::Table,
    overrides: toml::Table,
    path: &mut Vec<String>,
) -> std::result::Result<(), String> {
    for (key, value) in overrides {
        path.push(key.clone());
        if let Some(existing) = target.get_mut(&key) {
            match (existing, value) {
                (toml::Value::Table(existing), toml::Value::Table(table)) => merge(existing, table, path)?,
                _ => return Err(path.join(".")),
            }
        } else {
            target.insert(key, value);
        }
        path.pop();
    }
    Ok(())
}
