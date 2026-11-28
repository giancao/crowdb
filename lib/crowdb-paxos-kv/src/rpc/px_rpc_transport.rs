// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#![allow(clippy::missing_errors_doc)]
//! crowdb-rpc client transport for the KV consensus service. Builds
//! flatbuffer requests, sends via `RpcClient::call`,
//! awaits `CallFuture`, and parses flatbuffer responses via the
//! zero-copy `Ref` wrappers.

mod dial;
mod heartbeat;
mod peer;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use flatbuffers::FlatBufferBuilder;

use crowdb_protocol::fb::FBMsgType;
use crowdb_protocol::fb_wrappers::kv_consensus::{
    FBAcceptedResponseRef, FBPreVoteResponseRef, FBPromiseResponseRef, FBRequestVoteResponseRef,
    FBSnapshotAbortResponseRef, FBSnapshotBeginResponseRef, FBSnapshotFinishResponseRef,
    FBSnapshotReadResponseRef, FBStepDownResponseRef,
};
use crowdb_protocol::kv_consensus_fb::{
    FBAcceptRequest, FBAcceptRequestArgs, FBAcceptedValue, FBAcceptedValueArgs, FBBatchChosenNotification,
    FBBatchChosenNotificationArgs, FBChosenNotification, FBChosenNotificationArgs, FBKvRetCode,
    FBPreVoteRequest, FBPreVoteRequestArgs, FBPrepareRequest, FBPrepareRequestArgs, FBRequestVoteRequest,
    FBRequestVoteRequestArgs, FBResolveFetchRequest, FBResolveFetchRequestArgs, FBResolveFetchResponse,
    FBResolveQueryRequest, FBResolveQueryRequestArgs, FBResolveQueryResponse, FBResolveSlot,
    FBSnapshotAbortRequest, FBSnapshotAbortRequestArgs, FBSnapshotBeginRequest, FBSnapshotBeginRequestArgs,
    FBSnapshotFinishRequest, FBSnapshotFinishRequestArgs, FBSnapshotReadRequest, FBSnapshotReadRequestArgs,
    FBStepDownRequest, FBStepDownRequestArgs,
};
use crowdb_rpc_ffi::{
    Buffer, ConnectionPoolError, ConnectionPoolIndex, RpcClient, RpcError, RpcServer, SelectedConnection,
};

use crate::cluster::px_kv_store::PxKvStore;
use crate::cluster::replica::{
    PxReplicaError, StepDownReply, StepDownRequestPayload, VoteReply, VoteRequestPayload,
};
use crate::paxos::resolve::{PxResolveAnswer, PxResolveQueryReply, PxResolveSlot};
use crate::paxos::roles::{
    PxAcceptReply, PxBallot, PxLogEntry, PxPrepareReply, PxProposalNumber, SlotIndex, MIN_PAYLOAD_VIEW_BYTES,
};

/// crowdb-rpc transport for the KV consensus service. Holds the
/// client-side `RpcServer` (manages connections), `RpcClient`
/// (request/response correlation), and a connection pool per
/// endpoint (round-robin across `pool_size` connections).
pub struct PxRpcTransport {
    server: Arc<RpcServer>,
    rpc: Arc<RpcClient>,
    connections: ConnectionPoolIndex,
    dials: dial::PeerDials,
    peer_store: Option<Weak<PxKvStore>>,
    discover_peer_listener: bool,
    next_req_id: AtomicU64,
    cluster_id: Option<String>,
    rdma_accept_prefix_bytes: usize,
}

fn finish_accept_prefix<'a>(
    builder: &mut FlatBufferBuilder<'a>,
    cluster_id: Option<&str>,
    mut args: FBAcceptRequestArgs<'a>,
) {
    // The empty vector's length field is the last word of the prefix.
    // Its bytes are appended as immutable views or as a contiguous suffix.
    let payload = builder.create_vector::<u8>(&[]);
    debug_assert_eq!(payload.value() as usize, std::mem::size_of::<u32>());
    args.value = Some(FBAcceptedValue::create(
        builder,
        &FBAcceptedValueArgs {
            slot: args.slot,
            round: args.round,
            leader_id: args.leader_id,
            term: args.term,
            payload: Some(payload),
        },
    ));
    args.target_cluster_id = cluster_id.map(|id| builder.create_string(id));
    let request = FBAcceptRequest::create(builder, &args);
    builder.finish(request, None);
}

impl std::fmt::Debug for PxRpcTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PxRpcTransport")
            .field("next_req_id", &self.next_req_id.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl PxRpcTransport {
    /// Create a new crowdb-rpc transport with a single connection per
    /// peer endpoint and default tunables (backward-compatible).
    #[must_use]
    pub fn new() -> Self {
        Self::with_pool_size(1, false, false, false, 4096, 2)
    }

    /// Create a new crowdb-rpc transport with `pool_size` connections
    /// per peer endpoint, using the given RPC tunables and `workers`
    /// I/O worker threads. The `RpcServer` is the client-side transport
    /// — it does not listen but is used to establish connections to
    /// remote endpoints.
    #[must_use]
    pub fn with_pool_size(
        pool_size: usize,
        enable_nagle: bool,
        quickack: bool,
        event_write: bool,
        send_queue_capacity: u32,
        workers: u32,
    ) -> Self {
        let server = Arc::new(RpcServer::with_engines(None, 1, workers));
        server.set_tcp_nodelay(!enable_nagle);
        server.set_quickack(quickack);
        server.set_event_write(event_write);
        server.set_send_queue_capacity(send_queue_capacity);
        server.start();
        server.register_conn_count_gauge("rpc.consensus.connections");
        Self::with_server(server, pool_size, None)
    }

    fn with_server(server: Arc<RpcServer>, pool_size: usize, peer_store: Option<Weak<PxKvStore>>) -> Self {
        let rpc = Arc::new(RpcClient::new());
        rpc.set_completion_pool_size(1024);
        rpc.start_reaper(3_000_000_000, 500_000_000);
        let cluster_id = std::env::var("CROWDB_PAXOS_KV_CLUSTER_ID").ok();
        let mut builder = FlatBufferBuilder::new();
        builder.force_defaults(true);
        finish_accept_prefix(
            &mut builder,
            cluster_id.as_deref(),
            FBAcceptRequestArgs::default(),
        );
        let rdma_accept_prefix_bytes = builder.finished_data().len();
        Self {
            server,
            rpc,
            connections: ConnectionPoolIndex::new(pool_size, None),
            dials: dial::PeerDials::default(),
            peer_store,
            discover_peer_listener: false,
            next_req_id: AtomicU64::new(1),
            cluster_id,
            rdma_accept_prefix_bytes,
        }
    }

    fn next_id(&self) -> u64 {
        self.next_req_id.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn rdma_accept_payload_target(&self, endpoint: &str) -> Option<usize> {
        let connection = self.connections.get_first(&normalize_endpoint(endpoint))?;
        let capacity = usize::try_from(connection.rdma_single_send_control_capacity()).ok()?;
        capacity
            .checked_sub(self.rdma_accept_prefix_bytes)
            .filter(|target| *target != 0)
    }

    async fn conn_for(&self, rpc_endpoint: &str) -> Result<SelectedConnection, PxReplicaError> {
        let normalized = normalize_endpoint(rpc_endpoint);
        if let Some(connection) = self.connections.get(&normalized) {
            return Ok(connection);
        }
        if self.peer_store.is_some() {
            return self.connect_peer(&normalized).await;
        }
        if self.discover_peer_listener {
            return self.connect_snapshot_peer(&normalized).await;
        }
        self.connect_standalone(&normalized)
    }

    fn notification_connection(&self, endpoint: &str) -> Result<SelectedConnection, PxReplicaError> {
        let normalized = normalize_endpoint(endpoint);
        if self.peer_store.is_some() {
            return self
                .connections
                .get(&normalized)
                .ok_or_else(|| rpc_error_to_px(RpcError::ConnectionClosed));
        }
        self.connect_standalone(&normalized)
    }

    fn connect_standalone(&self, normalized: &str) -> Result<SelectedConnection, PxReplicaError> {
        let (host, port) = parse_endpoint(normalized)
            .map_err(|e| PxReplicaError::Internal(format!("rpc connect parse endpoint: {e}")))?;
        self.connections
            .get_or_try_install(normalized, || {
                let conn = self
                    .server
                    .connect(&host, port)
                    .map_err(|e| PxReplicaError::Internal(format!("rpc connect to {host}:{port}: {e:?}")))?;
                self.rpc.attach(&conn);
                Ok(conn)
            })
            .map_err(|error| match error {
                ConnectionPoolError::Closed => {
                    PxReplicaError::Internal("connection closed during acquisition".into())
                }
                ConnectionPoolError::Connect(error) => error,
                ConnectionPoolError::Capacity { max_endpoints } => {
                    PxReplicaError::Internal(format!("endpoint connection limit {max_endpoints} reached"))
                }
            })
    }

    /// Convert an `RpcError` to `PxReplicaError`, dropping cached
    /// connections only when the connection itself failed. Timeout and
    /// queue pressure do not prove that the selected generation is dead.
    fn map_rpc_err(&self, e: RpcError, endpoint: &str, generation: u64) -> PxReplicaError {
        if self.peer_store.is_none() && rpc_error_invalidates_connection(e) {
            self.connections
                .invalidate(&normalize_endpoint(endpoint), generation);
        }
        rpc_error_to_px(e)
    }

    /// Send a `Prepare` request via crowdb-rpc.
    pub async fn send_prepare(
        &self,
        destination: ReplicaDestination<'_>,
        slot: u64,
        ballot: PxBallot,
        term: u64,
        group_id: u64,
        membership_epoch: u64,
    ) -> Result<PxPrepareReply, PxReplicaError> {
        let rpc_endpoint = destination.endpoint;
        let target_replica_id = destination.replica_id;
        let req_id = self.next_id();
        let conn = self.conn_for(rpc_endpoint).await?;
        let mut builder = FlatBufferBuilder::new();
        let target_cluster_id = self.cluster_id.as_deref().map(|id| builder.create_string(id));
        let args = FBPrepareRequestArgs {
            id: req_id,
            rpc_create_nano: 0,
            version: 1,
            slot,
            round: ballot.round,
            leader_id: ballot.leader_id,
            term,
            group_id,
            membership_epoch,
            target_replica_id,
            target_cluster_id,
        };
        let req = FBPrepareRequest::create(&mut builder, &args);
        builder.finish(req, None);
        let control = Buffer::from_bytes(builder.finished_data());
        let msg_type = FBMsgType::EPrepareRequest.0 as u16;
        let fut = self
            .rpc
            .call(&self.server, &conn, req_id, control, None, msg_type)
            .map_err(|e| self.map_rpc_err(e, rpc_endpoint, conn.generation()))?;
        let resp = fut
            .await
            .map_err(|e| self.map_rpc_err(e, rpc_endpoint, conn.generation()))?;
        let ctrl = resp
            .control
            .ok_or_else(|| PxReplicaError::Internal("prepare response missing control buffer".into()))?;
        let r = FBPromiseResponseRef::new(ctrl.bytes());
        if !r.valid() {
            return Err(PxReplicaError::Internal("prepare response malformed".into()));
        }
        check_ret_code(r.ret_code(), r.error_msg())?;
        if r.epoch_mismatch() {
            Ok(PxPrepareReply::EpochMismatch {
                responder_epoch: r.membership_epoch(),
            })
        } else if r.decided() {
            Ok(PxPrepareReply::Decided { slot: r.slot() })
        } else if r.term_stale() {
            Ok(PxPrepareReply::TermStale {
                slot: r.slot(),
                new_term: r.term(),
            })
        } else if r.rejected() {
            Ok(PxPrepareReply::Rejected {
                slot: r.slot(),
                current_promised: PxBallot::new(r.rejected_round(), r.rejected_leader_id()),
            })
        } else {
            // Promised — read the previously accepted value from the
            // nested FBAcceptedValue table so the proposer can adopt it.
            let accepted = r.previously_accepted().map(|av| PxLogEntry {
                slot: av.slot,
                ballot: PxBallot::new(av.round, av.leader_id),
                term: av.term,
                payload: av.payload.into(),
            });
            Ok(PxPrepareReply::Promised {
                slot: r.slot(),
                accepted,
            })
        }
    }

    /// Send a unary `Accept` request via crowdb-rpc.
    pub async fn send_accept(
        &self,
        destination: ReplicaDestination<'_>,
        entry: &PxLogEntry,
        group_id: u64,
        membership_epoch: u64,
    ) -> Result<PxAcceptReply, PxReplicaError> {
        let rpc_endpoint = destination.endpoint;
        let target_replica_id = destination.replica_id;
        let req_id = self.next_id();
        let conn = self.conn_for(rpc_endpoint).await?;
        let payload_len = u32::try_from(entry.payload.len())
            .map_err(|_| PxReplicaError::Internal("Accept payload exceeds its wire length".into()))?;
        let segments = entry.payload.segments();
        let split_control =
            payload_len != 0 && (!conn.is_rdma() || entry.payload.len() >= MIN_PAYLOAD_VIEW_BYTES);
        let control_capacity = 256 + self.cluster_id.as_deref().map_or(0, str::len);
        let operation_count: &[u8] = entry
            .payload
            .operation_count_bytes()
            .map_or(&[], |count| count.as_slice());
        let contiguous_payload_len = if split_control {
            operation_count.len()
        } else {
            entry.payload.len()
        };
        let capacity = control_capacity
            .checked_add(contiguous_payload_len)
            .filter(|&len| len <= flatbuffers::FLATBUFFERS_MAX_BUFFER_SIZE)
            .ok_or_else(|| PxReplicaError::Internal("Accept control exceeds its buffer size".into()))?;
        let mut bytes = Vec::with_capacity(capacity);
        bytes.resize(control_capacity, 0);
        let mut builder = FlatBufferBuilder::from_vec(bytes);
        builder.force_defaults(conn.is_rdma());
        finish_accept_prefix(
            &mut builder,
            self.cluster_id.as_deref(),
            FBAcceptRequestArgs {
                id: req_id,
                rpc_create_nano: 0,
                version: 1,
                slot: entry.slot,
                round: entry.ballot.round,
                leader_id: entry.ballot.leader_id,
                term: entry.term,
                group_id,
                membership_epoch,
                target_replica_id,
                ..FBAcceptRequestArgs::default()
            },
        );
        debug_assert!(!conn.is_rdma() || builder.finished_data().len() == self.rdma_accept_prefix_bytes);
        let (mut bytes, head) = builder.collapse();
        let length_offset = bytes.len() - std::mem::size_of::<u32>();
        bytes[length_offset..].copy_from_slice(&payload_len.to_le_bytes());
        if split_control {
            bytes.extend_from_slice(operation_count);
        } else {
            for part in entry.payload.parts() {
                bytes.extend_from_slice(part);
            }
        }
        let control = Buffer::from_vec_offset(bytes, head);
        let msg_type = FBMsgType::EAcceptRequest.0 as u16;
        let fut = if split_control {
            if let Some(parts) = segments {
                self.rpc
                    .call_control_chain(&self.server, &conn, req_id, control, &parts.tails, msg_type)
            } else {
                let payload = entry
                    .payload
                    .contiguous()
                    .ok_or_else(|| PxReplicaError::Internal("missing contiguous Accept payload".into()))?;
                let tail = Buffer::try_from_owned_bytes(payload.clone())
                    .map_err(|error| PxReplicaError::Internal(error.to_string()))?;
                self.rpc
                    .call_control_tail(&self.server, &conn, req_id, control, tail, msg_type)
            }
        } else {
            self.rpc
                .call(&self.server, &conn, req_id, control, None, msg_type)
        }
        .map_err(|e| self.map_rpc_err(e, rpc_endpoint, conn.generation()))?;
        let resp = fut
            .await
            .map_err(|e| self.map_rpc_err(e, rpc_endpoint, conn.generation()))?;
        let ctrl = resp
            .control
            .ok_or_else(|| PxReplicaError::Internal("accept response missing control buffer".into()))?;
        Self::decode_accept_response(ctrl.bytes())
    }

    fn decode_accept_response(bytes: &[u8]) -> Result<PxAcceptReply, PxReplicaError> {
        let r = FBAcceptedResponseRef::new(bytes);
        if !r.valid() {
            return Err(PxReplicaError::Internal("accept response malformed".into()));
        }
        check_ret_code(r.ret_code(), r.error_msg())?;
        if r.epoch_mismatch() {
            Ok(PxAcceptReply::EpochMismatch {
                responder_epoch: r.membership_epoch(),
            })
        } else if r.decided() {
            Ok(PxAcceptReply::Decided { slot: r.slot() })
        } else if r.term_stale() {
            Ok(PxAcceptReply::TermStale {
                slot: r.slot(),
                new_term: r.term(),
            })
        } else if r.rejected() {
            Ok(PxAcceptReply::Rejected {
                slot: r.slot(),
                current_promised: PxBallot::new(r.rejected_round(), r.rejected_leader_id()),
            })
        } else {
            Ok(PxAcceptReply::Accepted {
                slot: r.slot(),
                ballot: PxBallot::new(r.round(), r.leader_id()),
            })
        }
    }

    /// Send a `PreVote` request via crowdb-rpc.
    pub async fn send_pre_vote(
        &self,
        destination: ReplicaDestination<'_>,
        req: VoteRequestPayload,
        group_id: u64,
    ) -> Result<VoteReply, PxReplicaError> {
        let rpc_endpoint = destination.endpoint;
        let target_replica_id = destination.replica_id;
        let req_id = self.next_id();
        let conn = self.conn_for(rpc_endpoint).await?;
        let mut builder = FlatBufferBuilder::new();
        let target_cluster_id = self.cluster_id.as_deref().map(|id| builder.create_string(id));
        let args = FBPreVoteRequestArgs {
            id: req_id,
            rpc_create_nano: 0,
            version: 1,
            group_id,
            term: req.term,
            candidate_id: req.candidate_id,
            accepted_log_tip_slot: req.accepted_log_tip_slot,
            accepted_log_tip_term: req.accepted_log_tip_term,
            membership_epoch: req.membership_epoch,
            target_replica_id,
            target_cluster_id,
        };
        let fb_req = FBPreVoteRequest::create(&mut builder, &args);
        builder.finish(fb_req, None);
        let control = Buffer::from_bytes(builder.finished_data());
        let msg_type = FBMsgType::EPreVoteRequest.0 as u16;
        let fut = self
            .rpc
            .call(&self.server, &conn, req_id, control, None, msg_type)
            .map_err(|e| self.map_rpc_err(e, rpc_endpoint, conn.generation()))?;
        let resp = fut
            .await
            .map_err(|e| self.map_rpc_err(e, rpc_endpoint, conn.generation()))?;
        let ctrl = resp
            .control
            .ok_or_else(|| PxReplicaError::Internal("pre_vote response missing control buffer".into()))?;
        let r = FBPreVoteResponseRef::new(ctrl.bytes());
        if !r.valid() {
            return Err(PxReplicaError::Internal("pre_vote response malformed".into()));
        }
        check_ret_code(r.ret_code(), r.error_msg())?;
        Ok(VoteReply {
            term: r.term(),
            granted: r.granted(),
            contiguous_chosen: r.contiguous_chosen(),
            last_chosen_term: r.last_chosen_term(),
            highest_seen_slot: r.highest_seen_slot(),
        })
    }

    /// Send a `RequestVote` request via crowdb-rpc.
    pub async fn send_request_vote(
        &self,
        destination: ReplicaDestination<'_>,
        req: VoteRequestPayload,
        group_id: u64,
    ) -> Result<VoteReply, PxReplicaError> {
        let rpc_endpoint = destination.endpoint;
        let target_replica_id = destination.replica_id;
        let req_id = self.next_id();
        let conn = self.conn_for(rpc_endpoint).await?;
        let mut builder = FlatBufferBuilder::new();
        let target_cluster_id = self.cluster_id.as_deref().map(|id| builder.create_string(id));
        let args = FBRequestVoteRequestArgs {
            id: req_id,
            rpc_create_nano: 0,
            version: 1,
            group_id,
            term: req.term,
            candidate_id: req.candidate_id,
            accepted_log_tip_slot: req.accepted_log_tip_slot,
            accepted_log_tip_term: req.accepted_log_tip_term,
            membership_epoch: req.membership_epoch,
            target_replica_id,
            target_cluster_id,
        };
        let fb_req = FBRequestVoteRequest::create(&mut builder, &args);
        builder.finish(fb_req, None);
        let control = Buffer::from_bytes(builder.finished_data());
        let msg_type = FBMsgType::ERequestVoteRequest.0 as u16;
        let fut = self
            .rpc
            .call(&self.server, &conn, req_id, control, None, msg_type)
            .map_err(|e| self.map_rpc_err(e, rpc_endpoint, conn.generation()))?;
        let resp = fut
            .await
            .map_err(|e| self.map_rpc_err(e, rpc_endpoint, conn.generation()))?;
        let ctrl = resp
            .control
            .ok_or_else(|| PxReplicaError::Internal("request_vote response missing control buffer".into()))?;
        let r = FBRequestVoteResponseRef::new(ctrl.bytes());
        if !r.valid() {
            return Err(PxReplicaError::Internal("request_vote response malformed".into()));
        }
        check_ret_code(r.ret_code(), r.error_msg())?;
        Ok(VoteReply {
            term: r.term(),
            granted: r.granted(),
            contiguous_chosen: r.contiguous_chosen(),
            last_chosen_term: r.last_chosen_term(),
            highest_seen_slot: r.highest_seen_slot(),
        })
    }

    /// Send a `StepDown` request via crowdb-rpc.
    pub async fn send_step_down(
        &self,
        destination: ReplicaDestination<'_>,
        req: &StepDownRequestPayload,
        group_id: u64,
    ) -> Result<StepDownReply, PxReplicaError> {
        let rpc_endpoint = destination.endpoint;
        let target_replica_id = destination.replica_id;
        let req_id = self.next_id();
        let conn = self.conn_for(rpc_endpoint).await?;
        let mut builder = FlatBufferBuilder::new();
        let reason = builder.create_string(&req.reason);
        let target_cluster_id = self.cluster_id.as_deref().map(|id| builder.create_string(id));
        let args = FBStepDownRequestArgs {
            id: req_id,
            rpc_create_nano: 0,
            version: 1,
            group_id,
            term: req.term,
            target_leader_id: req.target_leader_id,
            reason: Some(reason),
            target_replica_id,
            target_cluster_id,
        };
        let fb_req = FBStepDownRequest::create(&mut builder, &args);
        builder.finish(fb_req, None);
        let control = Buffer::from_bytes(builder.finished_data());
        let msg_type = FBMsgType::EStepDownRequest.0 as u16;
        let fut = self
            .rpc
            .call(&self.server, &conn, req_id, control, None, msg_type)
            .map_err(|e| self.map_rpc_err(e, rpc_endpoint, conn.generation()))?;
        let resp = fut
            .await
            .map_err(|e| self.map_rpc_err(e, rpc_endpoint, conn.generation()))?;
        let ctrl = resp
            .control
            .ok_or_else(|| PxReplicaError::Internal("step_down response missing control buffer".into()))?;
        let r = FBStepDownResponseRef::new(ctrl.bytes());
        if !r.valid() {
            return Err(PxReplicaError::Internal("step_down response malformed".into()));
        }
        check_ret_code(r.ret_code(), r.error_msg())?;
        Ok(StepDownReply {
            accepted: r.accepted(),
            current_term: r.current_term(),
            current_leader_id: r.current_leader_id(),
        })
    }

    /// Ask a replica which proposals it accepted at `start_slot..=end_slot`.
    /// With `journal_bytes` it also reports the bytes of journal it holds
    /// from `start_slot` on. Read-only on the responder.
    pub async fn send_resolve_query(
        &self,
        destination: ReplicaDestination<'_>,
        group_id: u64,
        membership_epoch: u64,
        (start_slot, end_slot): (SlotIndex, SlotIndex),
        journal_bytes: bool,
    ) -> Result<PxResolveAnswer<PxResolveQueryReply>, PxReplicaError> {
        let rpc_endpoint = destination.endpoint;
        let req_id = self.next_id();
        let conn = self.conn_for(rpc_endpoint).await?;
        let mut builder = FlatBufferBuilder::new();
        let target_cluster_id = self.cluster_id.as_deref().map(|id| builder.create_string(id));
        let args = FBResolveQueryRequestArgs {
            id: req_id,
            rpc_create_nano: 0,
            group_id,
            target_replica_id: destination.replica_id,
            target_cluster_id,
            version: 1,
            membership_epoch,
            start_slot,
            end_slot,
            journal_bytes,
        };
        let fb_req = FBResolveQueryRequest::create(&mut builder, &args);
        builder.finish(fb_req, None);
        let control = Buffer::from_bytes(builder.finished_data());
        let msg_type = FBMsgType::EResolveQueryRequest.0 as u16;
        let fut = self
            .rpc
            .call(&self.server, &conn, req_id, control, None, msg_type)
            .map_err(|e| self.map_rpc_err(e, rpc_endpoint, conn.generation()))?;
        let resp = fut
            .await
            .map_err(|e| self.map_rpc_err(e, rpc_endpoint, conn.generation()))?;
        let ctrl = resp.control.ok_or_else(|| {
            PxReplicaError::Internal("resolve query response missing control buffer".into())
        })?;
        let r = flatbuffers::root::<FBResolveQueryResponse>(ctrl.bytes())
            .map_err(|_| PxReplicaError::Internal("resolve query response malformed".into()))?;
        check_ret_code(r.ret_code(), r.error_msg())?;
        if r.epoch_mismatch() {
            return Ok(PxResolveAnswer::EpochMismatch {
                responder_epoch: r.membership_epoch(),
            });
        }
        let slots = r
            .slots()
            .map(|slots| slots.iter().map(resolve_slot_from_fb).collect())
            .unwrap_or_default();
        Ok(PxResolveAnswer::Reply(PxResolveQueryReply {
            contiguous_applied: r.contiguous_applied(),
            trim_slot: r.trim_slot(),
            highest_accepted_slot: r.highest_accepted_slot(),
            slots,
            journal_bytes: r.journal_bytes(),
        }))
    }

    /// Fetch the entries a replica holds with the given identities. The
    /// reply may hold fewer than asked for; every entry's identity is
    /// checked by the caller.
    pub async fn send_resolve_fetch(
        &self,
        destination: ReplicaDestination<'_>,
        group_id: u64,
        membership_epoch: u64,
        wanted: &[(SlotIndex, PxProposalNumber)],
    ) -> Result<PxResolveAnswer<Vec<PxLogEntry>>, PxReplicaError> {
        let rpc_endpoint = destination.endpoint;
        let req_id = self.next_id();
        let conn = self.conn_for(rpc_endpoint).await?;
        let mut builder = FlatBufferBuilder::new();
        let target_cluster_id = self.cluster_id.as_deref().map(|id| builder.create_string(id));
        let slots: Vec<FBResolveSlot> = wanted
            .iter()
            .map(|(slot, number)| resolve_slot_to_fb(*slot, *number, true))
            .collect();
        let slots = builder.create_vector(&slots);
        let args = FBResolveFetchRequestArgs {
            id: req_id,
            rpc_create_nano: 0,
            group_id,
            target_replica_id: destination.replica_id,
            target_cluster_id,
            version: 1,
            membership_epoch,
            slots: Some(slots),
        };
        let fb_req = FBResolveFetchRequest::create(&mut builder, &args);
        builder.finish(fb_req, None);
        let control = Buffer::from_bytes(builder.finished_data());
        let msg_type = FBMsgType::EResolveFetchRequest.0 as u16;
        let fut = self
            .rpc
            .call(&self.server, &conn, req_id, control, None, msg_type)
            .map_err(|e| self.map_rpc_err(e, rpc_endpoint, conn.generation()))?;
        let resp = fut
            .await
            .map_err(|e| self.map_rpc_err(e, rpc_endpoint, conn.generation()))?;
        let ctrl = resp.control.ok_or_else(|| {
            PxReplicaError::Internal("resolve fetch response missing control buffer".into())
        })?;
        let r = flatbuffers::root::<FBResolveFetchResponse>(ctrl.bytes())
            .map_err(|_| PxReplicaError::Internal("resolve fetch response malformed".into()))?;
        check_ret_code(r.ret_code(), r.error_msg())?;
        if r.epoch_mismatch() {
            return Ok(PxResolveAnswer::EpochMismatch {
                responder_epoch: r.membership_epoch(),
            });
        }
        let entries = r
            .entries()
            .map(|entries| {
                entries
                    .iter()
                    .map(|entry| PxLogEntry {
                        slot: entry.slot(),
                        ballot: PxBallot::new(entry.round(), entry.leader_id()),
                        term: entry.term(),
                        payload: entry
                            .payload()
                            .map(|payload| bytes::Bytes::copy_from_slice(payload.bytes()))
                            .unwrap_or_default()
                            .into(),
                    })
                    .collect()
            })
            .unwrap_or_default();
        Ok(PxResolveAnswer::Reply(entries))
    }

    /// Send a fire-and-forget `ChosenNotification` via crowdb-rpc. No
    /// reply is expected — the frame is sent with no completion callback.
    pub fn send_chosen(
        &self,
        destination: ReplicaDestination<'_>,
        group_id: u64,
        slot: u64,
        chosen: PxProposalNumber,
    ) -> Result<(), PxReplicaError> {
        let rpc_endpoint = destination.endpoint;
        let target_replica_id = destination.replica_id;
        let req_id = self.next_id();
        let conn = self.notification_connection(rpc_endpoint)?;
        let mut builder = FlatBufferBuilder::new();
        let target_cluster_id = self.cluster_id.as_deref().map(|id| builder.create_string(id));
        let args = FBChosenNotificationArgs {
            id: req_id,
            rpc_create_nano: 0,
            version: 1,
            group_id,
            slot,
            term: chosen.term,
            leader_id: chosen.ballot.leader_id,
            ballot_round: chosen.ballot.round,
            target_replica_id,
            target_cluster_id,
        };
        let fb_req = FBChosenNotification::create(&mut builder, &args);
        builder.finish(fb_req, None);
        let control = Buffer::from_bytes(builder.finished_data());
        let msg_type = FBMsgType::EChosenNotification.0 as u16;
        self.rpc
            .send_one_way(&self.server, &conn, req_id, control, None, msg_type)
            .map_err(|e| self.map_rpc_err(e, rpc_endpoint, conn.generation()))
    }

    /// Send a fire-and-forget `BatchChosenNotification` via crowdb-rpc: the
    /// proposals of number `chosen` at `start_slot..=end_slot`.
    pub fn send_batch_chosen(
        &self,
        destination: ReplicaDestination<'_>,
        group_id: u64,
        start_slot: u64,
        end_slot: u64,
        chosen: PxProposalNumber,
    ) -> Result<(), PxReplicaError> {
        let rpc_endpoint = destination.endpoint;
        let target_replica_id = destination.replica_id;
        let req_id = self.next_id();
        let conn = self.notification_connection(rpc_endpoint)?;
        let mut builder = FlatBufferBuilder::new();
        let target_cluster_id = self.cluster_id.as_deref().map(|id| builder.create_string(id));
        let args = FBBatchChosenNotificationArgs {
            id: req_id,
            rpc_create_nano: 0,
            version: 1,
            group_id,
            start_slot,
            end_slot,
            term: chosen.term,
            leader_id: chosen.ballot.leader_id,
            ballot_round: chosen.ballot.round,
            target_replica_id,
            target_cluster_id,
        };
        let fb_req = FBBatchChosenNotification::create(&mut builder, &args);
        builder.finish(fb_req, None);
        let control = Buffer::from_bytes(builder.finished_data());
        let msg_type = FBMsgType::EBatchChosenNotification.0 as u16;
        self.rpc
            .send_one_way(&self.server, &conn, req_id, control, None, msg_type)
            .map_err(|e| self.map_rpc_err(e, rpc_endpoint, conn.generation()))
    }

    pub(crate) async fn snapshot_begin(
        &self,
        rpc_endpoint: &str,
        group_id: u64,
        max_chunk_bytes: u32,
    ) -> Result<SnapshotBeginReply, SnapshotTransferError> {
        let req_id = self.next_id();
        let conn = self
            .conn_for(rpc_endpoint)
            .await
            .map_err(SnapshotTransferError::Transport)?;
        let mut builder = FlatBufferBuilder::new();
        let request = FBSnapshotBeginRequest::create(
            &mut builder,
            &FBSnapshotBeginRequestArgs {
                id: req_id,
                rpc_create_nano: 0,
                group_id,
                max_chunk_bytes,
            },
        );
        builder.finish(request, None);
        let control = Buffer::from_bytes(builder.finished_data());
        let future = self
            .rpc
            .call(
                &self.server,
                &conn,
                req_id,
                control,
                None,
                FBMsgType::ESnapshotBeginRequest.0 as u16,
            )
            .map_err(|error| {
                SnapshotTransferError::Transport(self.map_rpc_err(error, rpc_endpoint, conn.generation()))
            })?;
        let response = future.await.map_err(|error| {
            SnapshotTransferError::Transport(self.map_rpc_err(error, rpc_endpoint, conn.generation()))
        })?;
        let control = response.control.ok_or_else(|| {
            SnapshotTransferError::Protocol("snapshot Begin response missing control".into())
        })?;
        let view = FBSnapshotBeginResponseRef::new(control.bytes());
        if !view.valid() {
            return Err(SnapshotTransferError::Protocol(
                "snapshot Begin response malformed".into(),
            ));
        }
        check_snapshot_ret_code(view.ret_code(), view.error_msg())?;
        Ok(SnapshotBeginReply {
            identity: SnapshotIdentity {
                boot_nonce: view.boot_nonce(),
                session_number: view.session_number(),
            },
            group_id: view.group_id(),
            engine_format: view.engine_format(),
            at_slot: view.at_slot(),
            term_at_slot: view.term_at_slot(),
            membership_epoch: view.membership_epoch(),
            chunk_bytes: view.chunk_bytes(),
            total_bytes: view.total_bytes(),
            final_crc32c: view.final_crc32c(),
        })
    }

    pub(crate) async fn snapshot_read(
        &self,
        rpc_endpoint: &str,
        identity: SnapshotIdentity,
        offset: u64,
    ) -> Result<SnapshotReadReply, SnapshotTransferError> {
        let req_id = self.next_id();
        let conn = self
            .conn_for(rpc_endpoint)
            .await
            .map_err(SnapshotTransferError::Transport)?;
        let mut builder = FlatBufferBuilder::new();
        let request = FBSnapshotReadRequest::create(
            &mut builder,
            &FBSnapshotReadRequestArgs {
                id: req_id,
                rpc_create_nano: 0,
                boot_nonce: identity.boot_nonce,
                session_number: identity.session_number,
                offset,
            },
        );
        builder.finish(request, None);
        let control = Buffer::from_bytes(builder.finished_data());
        let future = self
            .rpc
            .call(
                &self.server,
                &conn,
                req_id,
                control,
                None,
                FBMsgType::ESnapshotReadRequest.0 as u16,
            )
            .map_err(|error| {
                SnapshotTransferError::Transport(self.map_rpc_err(error, rpc_endpoint, conn.generation()))
            })?;
        let response = future.await.map_err(|error| {
            SnapshotTransferError::Transport(self.map_rpc_err(error, rpc_endpoint, conn.generation()))
        })?;
        let control = response.control.ok_or_else(|| {
            SnapshotTransferError::Protocol("snapshot Read response missing control".into())
        })?;
        let view = FBSnapshotReadResponseRef::new(control.bytes());
        if !view.valid() {
            return Err(SnapshotTransferError::Protocol(
                "snapshot Read response malformed".into(),
            ));
        }
        check_snapshot_ret_code(view.ret_code(), view.error_msg())?;
        Ok(SnapshotReadReply {
            identity: SnapshotIdentity {
                boot_nonce: view.boot_nonce(),
                session_number: view.session_number(),
            },
            offset: view.offset(),
            payload_crc32c: view.payload_crc32c(),
            done: view.done(),
            data: response.data.map_or_else(Vec::new, |data| data.bytes().to_vec()),
        })
    }

    pub(crate) async fn snapshot_finish(
        &self,
        rpc_endpoint: &str,
        identity: SnapshotIdentity,
        final_offset: u64,
    ) -> Result<(), SnapshotTransferError> {
        let req_id = self.next_id();
        let conn = self
            .conn_for(rpc_endpoint)
            .await
            .map_err(SnapshotTransferError::Transport)?;
        let mut builder = FlatBufferBuilder::new();
        let request = FBSnapshotFinishRequest::create(
            &mut builder,
            &FBSnapshotFinishRequestArgs {
                id: req_id,
                rpc_create_nano: 0,
                boot_nonce: identity.boot_nonce,
                session_number: identity.session_number,
                final_offset,
            },
        );
        builder.finish(request, None);
        let control = Buffer::from_bytes(builder.finished_data());
        let future = self
            .rpc
            .call(
                &self.server,
                &conn,
                req_id,
                control,
                None,
                FBMsgType::ESnapshotFinishRequest.0 as u16,
            )
            .map_err(|error| {
                SnapshotTransferError::Transport(self.map_rpc_err(error, rpc_endpoint, conn.generation()))
            })?;
        let response = future.await.map_err(|error| {
            SnapshotTransferError::Transport(self.map_rpc_err(error, rpc_endpoint, conn.generation()))
        })?;
        let control = response.control.ok_or_else(|| {
            SnapshotTransferError::Protocol("snapshot Finish response missing control".into())
        })?;
        let view = FBSnapshotFinishResponseRef::new(control.bytes());
        if !view.valid()
            || view.boot_nonce() != identity.boot_nonce
            || view.session_number() != identity.session_number
        {
            return Err(SnapshotTransferError::Protocol(
                "snapshot Finish response identity mismatch".into(),
            ));
        }
        check_snapshot_ret_code(view.ret_code(), view.error_msg())
    }

    pub(crate) async fn snapshot_abort(&self, rpc_endpoint: &str, identity: SnapshotIdentity) {
        let Ok(conn) = self.conn_for(rpc_endpoint).await else {
            return;
        };
        let req_id = self.next_id();
        let mut builder = FlatBufferBuilder::new();
        let request = FBSnapshotAbortRequest::create(
            &mut builder,
            &FBSnapshotAbortRequestArgs {
                id: req_id,
                rpc_create_nano: 0,
                boot_nonce: identity.boot_nonce,
                session_number: identity.session_number,
            },
        );
        builder.finish(request, None);
        let control = Buffer::from_bytes(builder.finished_data());
        let Ok(future) = self.rpc.call(
            &self.server,
            &conn,
            req_id,
            control,
            None,
            FBMsgType::ESnapshotAbortRequest.0 as u16,
        ) else {
            return;
        };
        let Ok(response) = future.await else {
            return;
        };
        let Some(control) = response.control else {
            return;
        };
        let view = FBSnapshotAbortResponseRef::new(control.bytes());
        let _ = view.valid() && view.ret_code() == FBKvRetCode::Success;
    }

    /// Test-only: send a frame with arbitrary control bytes and a
    /// caller-chosen `msg_type`, bypassing the flatbuffer build step.
    /// Returns the raw `Response` so the test can inspect the control
    /// buffer. Used by R120 to verify the server's deserialization
    /// guard rejects malformed `EAcceptRequest` frames.
    #[cfg(feature = "test-util")]
    pub async fn send_raw_request(
        &self,
        rpc_endpoint: &str,
        req_id: u64,
        msg_type: u16,
        control: Buffer,
    ) -> Result<crowdb_rpc_ffi::Response, PxReplicaError> {
        let conn = self.conn_for(rpc_endpoint).await?;
        let fut = self
            .rpc
            .call(&self.server, &conn, req_id, control, None, msg_type)
            .map_err(|e| self.map_rpc_err(e, rpc_endpoint, conn.generation()))?;
        let resp = fut
            .await
            .map_err(|e| self.map_rpc_err(e, rpc_endpoint, conn.generation()))?;
        Ok(resp)
    }

    /// Classify a transport error without requiring a live connection.
    #[cfg(feature = "test-util")]
    #[must_use]
    pub fn classify_error_for_tests(error: RpcError) -> PxReplicaError {
        rpc_error_to_px(error)
    }

    /// Report whether a transport error proves the selected connection dead.
    #[cfg(feature = "test-util")]
    #[must_use]
    pub fn error_invalidates_connection_for_tests(error: RpcError) -> bool {
        rpc_error_invalidates_connection(error)
    }
}

impl Default for PxRpcTransport {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SnapshotIdentity {
    pub boot_nonce: u64,
    pub session_number: u64,
}

#[derive(Debug)]
pub(crate) struct SnapshotBeginReply {
    pub identity: SnapshotIdentity,
    pub group_id: u64,
    pub engine_format: u8,
    pub at_slot: u64,
    pub term_at_slot: u64,
    pub membership_epoch: u64,
    pub chunk_bytes: u32,
    pub total_bytes: u64,
    pub final_crc32c: u32,
}

#[derive(Debug)]
pub(crate) struct SnapshotReadReply {
    pub identity: SnapshotIdentity,
    pub offset: u64,
    pub payload_crc32c: u32,
    pub done: bool,
    pub data: Vec<u8>,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum SnapshotTransferError {
    #[error("snapshot transport: {0}")]
    Transport(PxReplicaError),
    #[error("snapshot session not found: {0}")]
    NotFound(String),
    #[error("snapshot session expired: {0}")]
    Expired(String),
    #[error("snapshot offset rejected: {0}")]
    InvalidOffset(String),
    #[error("snapshot source at capacity: {0}")]
    Backpressure(String),
    #[error("snapshot topology changed: {0}")]
    TopologyChanged(String),
    #[error("snapshot integrity failure: {0}")]
    Integrity(String),
    #[error("snapshot protocol failure: {0}")]
    Protocol(String),
}

mod connection;
use connection::{
    check_ret_code, check_snapshot_ret_code, normalize_endpoint, parse_endpoint,
    rpc_error_invalidates_connection, rpc_error_to_px,
};

pub use connection::ReplicaDestination;
#[cfg(feature = "test-util")]
pub use dial::{PeerDial, PeerDials};

pub(crate) fn resolve_slot_to_fb(slot: SlotIndex, number: PxProposalNumber, durable: bool) -> FBResolveSlot {
    FBResolveSlot::new(
        slot,
        number.term,
        number.ballot.round,
        number.ballot.leader_id,
        durable,
    )
}

pub(crate) fn resolve_slot_from_fb(slot: &FBResolveSlot) -> PxResolveSlot {
    PxResolveSlot {
        slot: slot.slot(),
        number: PxProposalNumber::new(slot.term(), PxBallot::new(slot.round(), slot.leader_id())),
        durable: slot.durable(),
    }
}
