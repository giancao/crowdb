// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_access_iceberg::wire::BearerAuthenticator;
use crowdb_common::private_file::read_private_text;
use std::{collections::BTreeMap, io, path::Path};

/// Server credentials from a mode-0600 file. Deliberately has no Debug or Serialize implementation.
pub struct AccessSecrets(BTreeMap<String, String>);

impl AccessSecrets {
    /// # Errors
    /// Rejects exposed, duplicate, unknown and malformed credential entries.
    pub fn load(path: Option<&Path>) -> io::Result<Self> {
        let path = path.ok_or_else(|| io::Error::other("common.credentials_file is required"))?;
        let mut values = BTreeMap::new();
        for line in read_private_text(path, 4096)?.lines() {
            let (name, value) = line
                .split_once('=')
                .ok_or_else(|| io::Error::other("invalid credential entry"))?;
            if !matches!(
                name,
                "CROWDB_S3_MASTER_KEY"
                    | "CROWDB_ICEBERG_READ_TOKEN"
                    | "CROWDB_ICEBERG_WRITE_TOKEN"
                    | "CROWDB_ICEBERG_MANAGE_TOKEN"
                    | "CROWDB_ICEBERG_CLEAR_TOKEN"
                    | "CROWDB_DATASET_READ_TOKEN"
            ) || value.is_empty()
                || value.contains(char::is_control)
                || values.insert(name.to_owned(), value.to_owned()).is_some()
            {
                return Err(io::Error::other("invalid or duplicate credential entry"));
            }
        }
        Ok(Self(values))
    }

    /// # Errors
    /// Returns the name of a missing credential.
    pub fn required(&self, name: &str) -> io::Result<&str> {
        self.0
            .get(name)
            .map(String::as_str)
            .ok_or_else(|| io::Error::other(format!("missing credential {name}")))
    }

    /// # Errors
    /// Rejects an incomplete or invalid role mapping.
    pub fn iceberg(&self) -> io::Result<BearerAuthenticator> {
        BearerAuthenticator::new(
            self.required("CROWDB_ICEBERG_READ_TOKEN")?,
            self.required("CROWDB_ICEBERG_WRITE_TOKEN")?,
            self.required("CROWDB_ICEBERG_MANAGE_TOKEN")?,
            self.required("CROWDB_ICEBERG_CLEAR_TOKEN")?,
        )
        .map_err(|error| io::Error::other(format!("invalid Iceberg role credentials: {error}")))
    }

    #[must_use]
    pub fn has_iceberg_credentials(&self) -> bool {
        self.0.keys().any(|name| name.starts_with("CROWDB_ICEBERG_"))
    }

    /// # Errors
    /// Requires either the provisioned Dataset bearer or its deployment master key.
    pub fn dataset(&self) -> io::Result<String> {
        if let Some(token) = self.0.get("CROWDB_DATASET_READ_TOKEN") {
            return Ok(token.clone());
        }
        Ok(crowdb_protocol::dataset_auth::deployment_bearer(
            self.required("CROWDB_S3_MASTER_KEY")?,
        ))
    }
}
