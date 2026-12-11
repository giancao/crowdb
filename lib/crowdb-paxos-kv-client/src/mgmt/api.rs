// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The requests of `crowdb-paxos-kv-server`'s management API, as methods
//! of [`ServerClient`]. Their request and response DTOs live in
//! `crowdb_protocol::mgmt`.

use crowdb_protocol::mgmt::{
    AddGroupRequest, AddStoreRequest, DecideThroughRequest, DecideThroughResult, Group0DiscoveryRequest,
    GroupSummary, JoinGroupRequest, JoinGroupResult, RemoteListResponse, RemoteReplicaInfo, StepDownRequest,
    StepDownResult, StoreDetail, StoreListResponse, StoreSummary, SystemInitRequest, SystemInitResponse,
    SystemPrepareRequest,
};

use super::{log_ops_http, Error, Result, ServerClient};

// ── Client methods ─────────────────────────────────────────────────

impl ServerClient {
    /// List one replica's retained roots in ascending sequence.
    ///
    /// # Errors
    /// Returns the node's identity, storage or transport error.
    pub async fn list_local_roots(
        &self,
        sid: u64,
        gid: u64,
        rid: u64,
    ) -> Result<Vec<crowdb_protocol::mgmt::LocalRootInfo>> {
        self.get_json(&format!("/stores/{sid}/groups/{gid}/replicas/{rid}/roots"))
            .await
    }

    /// Check one retained root on the specified replica.
    ///
    /// # Errors
    /// Returns its verification or transport error.
    pub async fn check_local_root(&self, sid: u64, gid: u64, rid: u64, sequence: u64) -> Result<()> {
        self.get_json(&format!(
            "/stores/{sid}/groups/{gid}/replicas/{rid}/roots/{sequence}/check"
        ))
        .await
    }

    /// Select the replica's latest root and resume its journal.
    ///
    /// # Errors
    /// Returns the verification, recovery or transport error.
    pub async fn set_latest_local_root(&self, sid: u64, gid: u64, rid: u64, sequence: u64) -> Result<()> {
        self.post_empty(
            &format!("/stores/{sid}/groups/{gid}/replicas/{rid}/roots/{sequence}/latest"),
            &(),
        )
        .await
    }

    /// `GET /stores`.
    ///
    /// # Errors
    /// Transport / decode failures bubble up as `Error::UpstreamRpc`.
    pub async fn list_stores(&self) -> Result<Vec<StoreSummary>> {
        let r: StoreListResponse = self.get_json("/stores").await?;
        Ok(r.stores)
    }

    /// `GET /stores/{sid}`.
    ///
    /// # Errors
    /// `Error::NotFound`-style mapping is deferred to callers; server
    /// errors surface as `Error::UpstreamRpc`.
    pub async fn get_store(&self, sid: u64) -> Result<StoreDetail> {
        self.get_json(&format!("/stores/{sid}")).await
    }

    /// `POST /stores`.
    ///
    /// # Errors
    /// Surfaces the server's structured error response as
    /// `Error::UpstreamRpc`.
    pub async fn add_store(&self, req: &AddStoreRequest) -> Result<StoreSummary> {
        self.post_json("/stores", req).await
    }

    /// `DELETE /stores/{sid}`.
    ///
    /// # Errors
    /// Transport or non-2xx status codes surface as `Error::UpstreamRpc`.
    pub async fn remove_store(&self, sid: u64) -> Result<()> {
        self.delete_path(&format!("/stores/{sid}")).await
    }

    /// Remove the store when no group is in it: the node removes nothing
    /// of a store that holds a group.
    ///
    /// # Errors
    /// Returns an upstream error; a node without the store answers not
    /// found, one whose store holds a group answers a conflict.
    pub async fn remove_empty_store(&self, sid: u64) -> Result<()> {
        self.delete_with_conditions(
            &format!("/stores/{sid}"),
            DeleteConditions {
                empty_store: true,
                ..DeleteConditions::default()
            },
        )
        .await
    }

    /// `GET /stores/{sid}/groups`.
    ///
    /// # Errors
    /// Transport / decode failures surface as `Error::UpstreamRpc`.
    pub async fn list_groups(&self, sid: u64) -> Result<Vec<GroupSummary>> {
        self.get_json(&format!("/stores/{sid}/groups")).await
    }

    /// `POST /stores/{sid}/groups`.
    ///
    /// # Errors
    /// Transport / non-2xx status codes surface as `Error::UpstreamRpc`.
    pub async fn add_group(&self, sid: u64, req: &AddGroupRequest) -> Result<()> {
        self.post_empty(&format!("/stores/{sid}/groups"), req).await
    }

    /// Read durable creation ownership independently of current runtime health.
    ///
    /// # Errors
    /// Rejects unavailable, absent or malformed ownership observations.
    pub async fn group_creation(
        &self,
        sid: u64,
        gid: u64,
    ) -> Result<crowdb_protocol::mgmt::GroupCreationStatus> {
        self.get_json(&format!("/stores/{sid}/groups/{gid}/creation"))
            .await
    }

    /// Import a new replica's snapshot before it participates in voting.
    /// Returns where the replica starts from.
    ///
    /// # Errors
    /// Returns transport or snapshot import failures.
    pub async fn join_group(&self, sid: u64, gid: u64, req: &JoinGroupRequest) -> Result<JoinGroupResult> {
        let path = if sid == 0 && gid == 0 {
            "/system/join".to_owned()
        } else {
            format!("/stores/{sid}/groups/{gid}/join")
        };
        self.post_json(&path, req).await
    }

    /// `DELETE /stores/{sid}/groups/{gid}`.
    ///
    /// # Errors
    /// Transport / non-2xx status codes surface as `Error::UpstreamRpc`.
    pub async fn remove_group(&self, sid: u64, gid: u64) -> Result<()> {
        self.delete_path(&format!("/stores/{sid}/groups/{gid}")).await
    }

    /// Remove the group of one replica: the node removes nothing when the
    /// replica it holds of the group is another one.
    ///
    /// # Errors
    /// Returns an upstream error; a node that holds no group, or another
    /// replica of it, answers not found.
    pub async fn remove_replica(&self, sid: u64, gid: u64, replica_id: u64) -> Result<()> {
        self.delete_with_conditions(
            &format!("/stores/{sid}/groups/{gid}"),
            DeleteConditions {
                replica_id: Some(replica_id),
                ..DeleteConditions::default()
            },
        )
        .await
    }

    /// Delete the exact replica while Group 0 still owns the specified deletion.
    ///
    /// # Errors
    /// A stale revision, node failure, or absent replica returns an upstream error.
    pub async fn remove_replica_for_deletion(
        &self,
        sid: u64,
        gid: u64,
        replica_id: u64,
        revision: u64,
    ) -> Result<()> {
        self.delete_with_conditions(
            &format!("/stores/{sid}/groups/{gid}"),
            DeleteConditions {
                replica_id: Some(replica_id),
                deletion: Some(revision),
                ..DeleteConditions::default()
            },
        )
        .await
    }

    /// Remove the group of one replica that a membership change took out:
    /// fenced to the epoch of that change and to the replica.
    ///
    /// # Errors
    /// Returns an upstream error, including a conflict for a stale epoch; a
    /// node that holds no group, or another replica of it, answers not found.
    pub async fn remove_replica_at_epoch(
        &self,
        sid: u64,
        gid: u64,
        replica_id: u64,
        epoch: u64,
    ) -> Result<()> {
        self.delete_with_conditions(
            &format!("/stores/{sid}/groups/{gid}"),
            DeleteConditions {
                install: Some((epoch, None)),
                replica_id: Some(replica_id),
                ..DeleteConditions::default()
            },
        )
        .await
    }

    /// `GET /stores/{sid}/groups/{gid}/remotes`.
    ///
    /// # Errors
    /// Transport / decode failures surface as `Error::UpstreamRpc`.
    pub async fn list_remote_replicas(&self, sid: u64, gid: u64) -> Result<Vec<RemoteReplicaInfo>> {
        let r: RemoteListResponse = self
            .get_json(&format!("/stores/{sid}/groups/{gid}/remotes"))
            .await?;
        Ok(r.remotes)
    }

    /// `POST /stores/{sid}/groups/{gid}/remotes` — add one-or-more
    /// remote replicas in a single call.
    ///
    /// # Errors
    /// Transport / non-2xx status codes surface as `Error::UpstreamRpc`.
    pub async fn add_remote_replicas(&self, sid: u64, gid: u64, remotes: &[RemoteReplicaInfo]) -> Result<()> {
        self.add_remote_replicas_with_epoch(sid, gid, remotes, None).await
    }

    /// Add remotes while fencing the request to a membership epoch.
    ///
    /// # Errors
    /// Returns an upstream error, including a conflict for a stale epoch.
    pub async fn add_remote_replicas_at_epoch(
        &self,
        sid: u64,
        gid: u64,
        remotes: &[RemoteReplicaInfo],
        epoch: u64,
        boundary: Option<u64>,
    ) -> Result<()> {
        self.add_remote_replicas_with_epoch(sid, gid, remotes, Some((epoch, boundary)))
            .await
    }

    async fn add_remote_replicas_with_epoch(
        &self,
        sid: u64,
        gid: u64,
        remotes: &[RemoteReplicaInfo],
        install: Option<(u64, Option<u64>)>,
    ) -> Result<()> {
        self.post_empty_with_epoch(&format!("/stores/{sid}/groups/{gid}/remotes"), remotes, install)
            .await
    }

    /// `DELETE /stores/{sid}/groups/{gid}/remotes/{rid}`.
    ///
    /// # Errors
    /// Transport / non-2xx status codes surface as `Error::UpstreamRpc`.
    pub async fn remove_remote_replica(&self, sid: u64, gid: u64, rid: u64) -> Result<()> {
        self.delete_remote_replica_with_epoch(sid, gid, rid, None).await
    }

    /// Remove a remote while fencing the request to a membership epoch.
    ///
    /// # Errors
    /// Returns an upstream error, including a conflict for a stale epoch.
    pub async fn remove_remote_replica_at_epoch(
        &self,
        sid: u64,
        gid: u64,
        rid: u64,
        epoch: u64,
        boundary: Option<u64>,
    ) -> Result<()> {
        self.delete_remote_replica_with_epoch(sid, gid, rid, Some((epoch, boundary)))
            .await
    }

    async fn delete_remote_replica_with_epoch(
        &self,
        sid: u64,
        gid: u64,
        rid: u64,
        install: Option<(u64, Option<u64>)>,
    ) -> Result<()> {
        self.delete_with_conditions(
            &format!("/stores/{sid}/groups/{gid}/remotes/{rid}"),
            DeleteConditions {
                install,
                ..DeleteConditions::default()
            },
        )
        .await
    }

    /// `POST /stores/{sid}/groups/{gid}/decide-through`. Asks the leader to
    /// have every slot up to `boundary_slot` decided.
    ///
    /// # Errors
    /// Transport / non-2xx status codes surface as `Error::UpstreamRpc`.
    pub async fn decide_through(
        &self,
        sid: u64,
        gid: u64,
        boundary_slot: u64,
    ) -> Result<DecideThroughResult> {
        self.post_json(
            &format!("/stores/{sid}/groups/{gid}/decide-through"),
            &DecideThroughRequest { boundary_slot },
        )
        .await
    }

    /// `POST /stores/{sid}/groups/{gid}/step-down`. Asks the node hosting
    /// this group to step down if it is currently leader. `accepted:
    /// false` in the result means the target was not leader (not an
    /// error) -- callers should treat that as "nothing to do" rather
    /// than retry.
    ///
    /// # Errors
    /// Transport / non-2xx status codes surface as `Error::UpstreamRpc`.
    pub async fn step_down(&self, sid: u64, gid: u64, req: &StepDownRequest) -> Result<StepDownResult> {
        self.post_json(&format!("/stores/{sid}/groups/{gid}/step-down?sync=true"), req)
            .await
    }

    /// Reserve the selected bootstrap operation before system-store creation.
    ///
    /// # Errors
    /// Returns persistence, transport or conflicting-ownership errors.
    pub async fn system_prepare(&self, req: &SystemPrepareRequest) -> Result<SystemPrepareRequest> {
        self.post_json("/system/prepare", req).await
    }

    /// Bootstrap the system group (store 0, group 0).
    ///
    /// # Errors
    /// Returns transport, persistence or conflicting-ownership errors.
    pub async fn system_init(&self, req: &SystemInitRequest) -> Result<SystemInitResponse> {
        self.post_json("/system/init", req).await
    }

    /// Persist Group 0 connection hints without changing group membership.
    ///
    /// # Errors
    /// Returns transport, validation, or persistence errors from the node.
    pub async fn set_group0_discovery(&self, seeds: Vec<String>) -> Result<Group0DiscoveryRequest> {
        self.post_json(
            "/system/group0-discovery",
            &Group0DiscoveryRequest {
                management_seeds: seeds,
            },
        )
        .await
    }

    // ── Transport helpers shared by mgmt methods ────────────────────

    async fn post_json<B: serde::Serialize + ?Sized, T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T> {
        let url = format!("{}{path}", self.base_url());
        let cid = crate::corr_id::current_or_new();
        let started = std::time::Instant::now();
        let resp = self
            .inner()
            .post(&url)
            .header(crate::corr_id::HEADER, &cid)
            .json(body)
            .send()
            .await
            .map_err(|e| {
                log_ops_http(
                    &cid,
                    "POST",
                    &url,
                    0,
                    started.elapsed().as_millis(),
                    Some(&format!("transport error: {e}")),
                );
                self.rpc_err(format!("POST {path}: {e}"))
            })?;
        let status = resp.status();
        log_ops_http(
            &cid,
            "POST",
            &url,
            status.as_u16(),
            started.elapsed().as_millis(),
            None,
        );
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(self.rpc_err(format!("POST {path}: HTTP {status}: {text}")));
        }
        resp.json::<T>()
            .await
            .map_err(|e| self.rpc_err(format!("POST {path}: decode: {e}")))
    }

    async fn post_empty<B: serde::Serialize + ?Sized>(&self, path: &str, body: &B) -> Result<()> {
        self.post_empty_with_epoch(path, body, None).await
    }

    async fn post_empty_with_epoch<B: serde::Serialize + ?Sized>(
        &self,
        path: &str,
        body: &B,
        install: Option<(u64, Option<u64>)>,
    ) -> Result<()> {
        self.post_install(path, body, install, None).await
    }

    pub(crate) async fn post_install<B: serde::Serialize + ?Sized>(
        &self,
        path: &str,
        body: &B,
        install: Option<(u64, Option<u64>)>,
        condition: Option<&str>,
    ) -> Result<()> {
        let url = format!("{}{path}", self.base_url());
        let cid = crate::corr_id::current_or_new();
        let started = std::time::Instant::now();
        let request = self.inner().post(&url).header(crate::corr_id::HEADER, &cid);
        let request = install_headers(request, install);
        let request = match condition {
            Some(value) => request.header(crowdb_protocol::mgmt::SYSTEM_INSTALL_CONDITION, value),
            None => request,
        };
        let resp = request.json(body).send().await.map_err(|e| {
            log_ops_http(
                &cid,
                "POST",
                &url,
                0,
                started.elapsed().as_millis(),
                Some(&format!("transport error: {e}")),
            );
            self.rpc_err(format!("POST {path}: {e}"))
        })?;
        let status = resp.status();
        log_ops_http(
            &cid,
            "POST",
            &url,
            status.as_u16(),
            started.elapsed().as_millis(),
            None,
        );
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(self.rpc_err(format!("POST {path}: HTTP {status}: {text}")));
        }
        Ok(())
    }

    async fn delete_path(&self, path: &str) -> Result<()> {
        self.delete_with_conditions(path, DeleteConditions::default())
            .await
    }

    async fn delete_with_conditions(&self, path: &str, conditions: DeleteConditions) -> Result<()> {
        let url = format!("{}{path}", self.base_url());
        let cid = crate::corr_id::current_or_new();
        let started = std::time::Instant::now();
        let request = self.inner().delete(&url).header(crate::corr_id::HEADER, &cid);
        let request = install_headers(request, conditions.install);
        let request = match conditions.replica_id {
            Some(replica_id) => request.header("x-crowdb-replica-id", replica_id),
            None => request,
        };
        let request = match conditions.deletion {
            Some(revision) => request.header("x-crowdb-deletion-revision", revision),
            None => request,
        };
        let request = if conditions.empty_store {
            request.header(crowdb_protocol::mgmt::EMPTY_STORE_CONDITION, "true")
        } else {
            request
        };
        let resp = request.send().await.map_err(|e| {
            log_ops_http(
                &cid,
                "DELETE",
                &url,
                0,
                started.elapsed().as_millis(),
                Some(&format!("transport error: {e}")),
            );
            self.rpc_err(format!("DELETE {path}: {e}"))
        })?;
        let status = resp.status();
        log_ops_http(
            &cid,
            "DELETE",
            &url,
            status.as_u16(),
            started.elapsed().as_millis(),
            None,
        );
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(self.rpc_err(format!("DELETE {path}: HTTP {status}: {text}")));
        }
        Ok(())
    }

    fn rpc_err(&self, status: impl Into<String>) -> Error {
        Error::UpstreamRpc {
            node_id: self.base_url().to_string(),
            status: status.into(),
        }
    }
}

/// What a node checks before it deletes: it deletes nothing when one of
/// them does not hold.
#[derive(Default)]
struct DeleteConditions {
    /// The membership epoch the request is fenced to, and its boundary.
    install: Option<(u64, Option<u64>)>,
    /// The replica the node must hold of the group.
    replica_id: Option<u64>,
    /// The revision of the deletion record Group 0 must still hold.
    deletion: Option<u64>,
    /// The store must hold no group.
    empty_store: bool,
}

/// The membership epoch an install is fenced to, and the boundary that
/// comes with that epoch.
fn install_headers(
    request: reqwest::RequestBuilder,
    install: Option<(u64, Option<u64>)>,
) -> reqwest::RequestBuilder {
    let Some((epoch, boundary)) = install else {
        return request;
    };
    let request = request.header("x-crowdb-membership-epoch", epoch);
    match boundary {
        Some(boundary) => request.header("x-crowdb-membership-boundary-slot", boundary),
        None => request,
    }
}
