// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Resolve handlers. Both are read-only: they take no promise, change no
//! acceptor state and write nothing to the journal.

use crowdb_protocol::kv_consensus_fb::{
    FBResolveFetchRequest, FBResolveFetchResponse, FBResolveFetchResponseArgs, FBResolveQueryRequest,
    FBResolveQueryResponse, FBResolveQueryResponseArgs, FBResolveSlot,
};

use super::{
    record_group_context, spawn_request, submit_error, submit_fb_response, Arc, FBAcceptedValue,
    FBAcceptedValueArgs, FBKvRetCode, FBMsgType, FlatBufferBuilder, PxRpcService, RpcServer, ServerRequest,
};
use crate::paxos::resolve::MAX_RESOLVE_QUERY_SLOTS;
use crate::rpc::px_rpc_transport::{resolve_slot_from_fb, resolve_slot_to_fb};

impl PxRpcService {
    pub(super) fn handle_resolve_query(&self, req: ServerRequest, server: &Arc<RpcServer>) {
        let req_id = req.request_id;
        let create_nano = req.rpc_create_nano;
        let conn_handle = req.conn_handle as usize;
        let msg_type = FBMsgType::EResolveQueryResponse.0 as u16;
        let store = Arc::clone(&self.store);
        let server = Arc::clone(server);
        // Off the I/O thread: the reply checksums every payload of the range.
        spawn_request(&self.rt, "resolve_query", store.store_id, async move {
            let fail = |code, message: &str| {
                submit_error(
                    &server,
                    conn_handle as *mut std::ffi::c_void,
                    req_id,
                    create_nano,
                    msg_type,
                    code,
                    message,
                );
            };
            let Ok(fb_req) = flatbuffers::root::<FBResolveQueryRequest>(req.control()) else {
                return fail(FBKvRetCode::InvalidArgument, "invalid request flatbuffer");
            };
            let group_id = fb_req.group_id();
            record_group_context(&store, group_id);
            let (start_slot, end_slot) = (fb_req.start_slot(), fb_req.end_slot());
            if end_slot < start_slot || end_slot - start_slot >= MAX_RESOLVE_QUERY_SLOTS {
                return fail(FBKvRetCode::InvalidArgument, "resolve query range");
            }
            let Some(group) = store.get_group(group_id) else {
                return fail(FBKvRetCode::NotFound, "px group not found");
            };
            let membership_epoch = group.membership_epoch();
            let mut builder = FlatBufferBuilder::new();
            let args = if fb_req.membership_epoch() == membership_epoch {
                let reply = match group
                    .local_replica()
                    .answer_resolve_query(start_slot, end_slot)
                    .await
                {
                    Ok(reply) => reply,
                    Err(error) => return fail(FBKvRetCode::Internal, &format!("journal read: {error}")),
                };
                let journal_bytes = if fb_req.journal_bytes() {
                    match group.local_replica().journal_bytes_from(start_slot).await {
                        Ok(bytes) => bytes,
                        Err(error) => {
                            return fail(FBKvRetCode::Internal, &format!("journal metadata: {error}"))
                        }
                    }
                } else {
                    0
                };
                let slots: Vec<FBResolveSlot> = reply
                    .slots
                    .iter()
                    .map(|held| resolve_slot_to_fb(held.slot, held.number, held.durable))
                    .collect();
                FBResolveQueryResponseArgs {
                    id: req_id,
                    rpc_create_nano: create_nano,
                    ret_code: FBKvRetCode::Success,
                    error_msg: None,
                    version: 1,
                    group_id,
                    membership_epoch,
                    epoch_mismatch: false,
                    contiguous_applied: reply.contiguous_applied,
                    trim_slot: reply.trim_slot,
                    highest_accepted_slot: reply.highest_accepted_slot,
                    slots: Some(builder.create_vector(&slots)),
                    journal_bytes,
                }
            } else {
                // Answered for no other configuration, and nothing adopted.
                FBResolveQueryResponseArgs {
                    id: req_id,
                    rpc_create_nano: create_nano,
                    ret_code: FBKvRetCode::Success,
                    error_msg: None,
                    version: 1,
                    group_id,
                    membership_epoch,
                    epoch_mismatch: true,
                    contiguous_applied: 0,
                    trim_slot: 0,
                    highest_accepted_slot: 0,
                    slots: None,
                    journal_bytes: 0,
                }
            };
            let response = FBResolveQueryResponse::create(&mut builder, &args);
            builder.finish(response, None);
            submit_fb_response(
                &server,
                conn_handle as *mut std::ffi::c_void,
                builder.collapse(),
                msg_type,
                req_id,
            );
        });
    }

    pub(super) fn handle_resolve_fetch(&self, req: ServerRequest, server: &Arc<RpcServer>) {
        let req_id = req.request_id;
        let create_nano = req.rpc_create_nano;
        let conn_handle = req.conn_handle as usize;
        let msg_type = FBMsgType::EResolveFetchResponse.0 as u16;
        let store = Arc::clone(&self.store);
        let server = Arc::clone(server);
        spawn_request(&self.rt, "resolve_fetch", store.store_id, async move {
            let fail = |code, message: &str| {
                submit_error(
                    &server,
                    conn_handle as *mut std::ffi::c_void,
                    req_id,
                    create_nano,
                    msg_type,
                    code,
                    message,
                );
            };
            let Ok(fb_req) = flatbuffers::root::<FBResolveFetchRequest>(req.control()) else {
                return fail(FBKvRetCode::InvalidArgument, "invalid request flatbuffer");
            };
            let group_id = fb_req.group_id();
            record_group_context(&store, group_id);
            let wanted: Vec<_> = fb_req
                .slots()
                .map(|slots| {
                    slots
                        .iter()
                        .map(|slot| {
                            let wanted = resolve_slot_from_fb(slot);
                            (wanted.slot, wanted.number)
                        })
                        .collect()
                })
                .unwrap_or_default();
            if wanted.len() as u64 > MAX_RESOLVE_QUERY_SLOTS {
                return fail(FBKvRetCode::InvalidArgument, "resolve fetch size");
            }
            let Some(group) = store.get_group(group_id) else {
                return fail(FBKvRetCode::NotFound, "px group not found");
            };
            let membership_epoch = group.membership_epoch();
            let epoch_mismatch = fb_req.membership_epoch() != membership_epoch;
            let held = if epoch_mismatch {
                Vec::new()
            } else {
                match group.local_replica().answer_resolve_fetch(&wanted).await {
                    Ok(held) => held,
                    Err(error) => return fail(FBKvRetCode::Internal, &format!("journal read: {error}")),
                }
            };
            let mut builder = FlatBufferBuilder::new();
            let entries = if epoch_mismatch {
                None
            } else {
                let entries: Vec<_> = held
                    .iter()
                    .map(|entry| {
                        let payload = builder.create_vector(&entry.payload.to_bytes());
                        FBAcceptedValue::create(
                            &mut builder,
                            &FBAcceptedValueArgs {
                                slot: entry.slot,
                                round: entry.ballot.round,
                                leader_id: entry.ballot.leader_id,
                                term: entry.term,
                                payload: Some(payload),
                            },
                        )
                    })
                    .collect();
                Some(builder.create_vector(&entries))
            };
            let response = FBResolveFetchResponse::create(
                &mut builder,
                &FBResolveFetchResponseArgs {
                    id: req_id,
                    rpc_create_nano: create_nano,
                    ret_code: FBKvRetCode::Success,
                    error_msg: None,
                    version: 1,
                    group_id,
                    membership_epoch,
                    epoch_mismatch,
                    entries,
                },
            );
            builder.finish(response, None);
            submit_fb_response(
                &server,
                conn_handle as *mut std::ffi::c_void,
                builder.collapse(),
                msg_type,
                req_id,
            );
        });
    }
}
