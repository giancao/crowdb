use std::collections::BTreeMap;

use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::catalog::{CatalogAuthority, CatalogContext, CatalogLifecycle, FormatAction};
use crate::file::{
    FileCredentials, FileGrant, FileGrantError, FileGrantIssuer, FileOperation, FileOperations, TableLocation,
};
use crate::key::{OperationId, TableId};

use super::Principal;

#[derive(Serialize)]
pub struct StorageCredential {
    prefix: String,
    config: BTreeMap<&'static str, String>,
}

impl From<FileCredentials> for StorageCredential {
    fn from(credentials: FileCredentials) -> Self {
        let grant = credentials.grant();
        Self {
            prefix: TableLocation {
                storage_namespace: grant.storage_namespace,
                catalog: grant.context.catalog,
                table: grant.table,
            }
            .to_string(),
            config: BTreeMap::from([
                ("s3.access-key-id", credentials.access_key_id().to_owned()),
                ("s3.secret-access-key", credentials.secret_access_key().to_owned()),
                ("s3.session-token", credentials.session_token().to_owned()),
                ("s3.session-token-expires-at-ms", grant.expires_ms.to_string()),
            ]),
        }
    }
}

#[derive(Serialize)]
pub struct LoadCredentialsResponse {
    #[serde(rename = "storage-credentials")]
    credentials: [StorageCredential; 1],
}

impl From<FileCredentials> for LoadCredentialsResponse {
    fn from(credentials: FileCredentials) -> Self {
        Self {
            credentials: [credentials.into()],
        }
    }
}

/// Issuance time is rounded down to a window of half the grant's lifetime, so a grant keeps at
/// least that half to live.
const fn stable_window_ms(ttl_ms: u64) -> u64 {
    ttl_ms / 2
}

fn window_nonce(issued_ms: u64) -> Result<OperationId, FileGrantError> {
    let mut digest = Sha256::new();
    digest.update(b"crowdb-iceberg-file-grant-window-v1");
    digest.update(issued_ms.to_be_bytes());
    OperationId::from_bytes(&digest.finalize()[..16]).map_err(|_| FileGrantError::Invalid)
}

#[derive(Clone, Copy, Debug)]
pub struct FileDelegationLimits {
    pub ttl_ms: u64,
    pub max_request_bytes: u64,
    pub max_file_bytes: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct FileDelegationTarget {
    pub storage_namespace: Option<crate::key::NamespaceId>,
    pub table: TableId,
    pub format_version: u8,
    pub staged: bool,
}

impl FileDelegationLimits {
    /// Requires a fresh Ready root/authority pair and live table or draft authorization.
    /// Refresh must reauthorize the bearer, never exchange an old file token.
    /// # Errors
    /// Rejects foreign/retired authorities and windows exceeding persisted delegation bounds.
    /// Also rejects invalid time windows and budgets, including issuer TTL violations.
    pub fn issue(
        self,
        issuer: &FileGrantIssuer,
        principal: Principal,
        context: CatalogContext,
        authority: &CatalogAuthority,
        target: FileDelegationTarget,
        now_ms: u64,
    ) -> Result<FileCredentials, FileGrantError> {
        self.issue_inner(issuer, principal, context, authority, target, now_ms, false)
    }

    /// Issues an explicit cleanup credential without adding deletion to `FileIO` grants.
    /// # Errors
    /// Rejects principals without table write rights or staged tables.
    pub fn issue_cleanup(
        self,
        issuer: &FileGrantIssuer,
        principal: Principal,
        context: CatalogContext,
        authority: &CatalogAuthority,
        target: FileDelegationTarget,
        now_ms: u64,
    ) -> Result<FileCredentials, FileGrantError> {
        if !principal.namespace_write || target.staged {
            return Err(FileGrantError::Forbidden);
        }
        self.issue_inner(issuer, principal, context, authority, target, now_ms, true)
    }

    #[allow(clippy::too_many_arguments)]
    fn issue_inner(
        self,
        issuer: &FileGrantIssuer,
        principal: Principal,
        context: CatalogContext,
        authority: &CatalogAuthority,
        target: FileDelegationTarget,
        now_ms: u64,
        cleanup: bool,
    ) -> Result<FileCredentials, FileGrantError> {
        authority.validate().map_err(|_| FileGrantError::Invalid)?;
        if authority.catalog != context.catalog || authority.lifecycle != CatalogLifecycle::Ready {
            return Err(FileGrantError::Forbidden);
        }
        if !authority
            .capabilities
            .supports(target.format_version, FormatAction::Read)
        {
            return Err(FileGrantError::Forbidden);
        }
        if self.ttl_ms > authority.admission_bounds.delegated_access_ms {
            return Err(FileGrantError::Bounds);
        }
        // Requests in one window share a grant, so clients can reuse connections and caches.
        let window_ms = stable_window_ms(self.ttl_ms);
        if window_ms == 0 {
            return Err(FileGrantError::Invalid);
        }
        let issued_ms = now_ms - now_ms % window_ms;
        let expires_ms = issued_ms
            .checked_add(self.ttl_ms)
            .ok_or(FileGrantError::Invalid)?;
        if expires_ms <= now_ms {
            return Err(FileGrantError::Invalid);
        }
        if expires_ms > i64::MAX as u64 {
            return Err(FileGrantError::Invalid);
        }
        let action = if target.staged {
            FormatAction::Create
        } else {
            FormatAction::Write
        };
        let operations = if cleanup {
            FileOperations::new(&[FileOperation::DeleteObject, FileOperation::DeleteObjects])?
        } else if principal.namespace_write && authority.capabilities.supports(target.format_version, action)
        {
            FileOperations::new(&[
                FileOperation::Head,
                FileOperation::Get,
                FileOperation::ListObjects,
                FileOperation::Put,
                FileOperation::CreateMultipart,
                FileOperation::UploadPart,
                FileOperation::ListParts,
                FileOperation::CompleteMultipart,
                FileOperation::AbortMultipart,
            ])?
        } else {
            FileOperations::new(&[
                FileOperation::Head,
                FileOperation::Get,
                FileOperation::ListObjects,
            ])?
        };
        let mut digest = Sha256::new();
        digest.update(b"crowdb-iceberg-file-principal-v1");
        digest.update(principal.name.as_bytes());
        issuer.issue(FileGrant {
            storage_namespace: target.storage_namespace,
            context,
            table: target.table,
            principal: digest.finalize().into(),
            nonce: window_nonce(issued_ms)?,
            issued_ms,
            expires_ms,
            operations,
            max_request_bytes: self.max_request_bytes,
            max_file_bytes: self.max_file_bytes,
        })
    }
}
