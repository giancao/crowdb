// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Root retention entries of the host catalog: retire roots, list the ones kept.

use super::stage_async_callbacks::{BlobReply, StatusReply};
use super::{error_code, sys, CatalogContext, ChunkRootCatalog, CtError};
use crate::error::check;
use std::ffi::c_void;
use tokio::sync::oneshot;

/// What a collection round starts with: how many roots the host retired, the
/// generations it still keeps (ascending) and whether the oldest is pinned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetainedRoots {
    pub retired: u64,
    pub generations: Vec<u64>,
    pub pinned: bool,
}

impl ChunkRootCatalog {
    /// Asks the host to retire the roots below `generation`, through the
    /// native catalog as a collection calls it; returns how many went.
    /// # Errors
    /// Returns the catalog's rejection or the host's failure.
    pub async fn retire_roots_before(&self, tree_id: u64, generation: u64) -> Result<u64, CtError> {
        type Reply = oneshot::Sender<(i32, u64)>;
        unsafe extern "C" fn completed(context: *mut c_void, status: i32, count: u64) {
            let _ = Box::from_raw(context.cast::<Reply>()).send((status, count));
        }
        let (sender, receiver) = oneshot::channel();
        let context = Box::into_raw(Box::new(sender)).cast::<c_void>();
        let status = unsafe {
            sys::ct_root_catalog_reclaim_before_async_v1(
                self.ptr.as_ptr(),
                tree_id,
                generation,
                completed,
                context,
            )
        };
        if status != 0 {
            unsafe { drop(Box::from_raw(context.cast::<Reply>())) };
            check(status)?;
        }
        let (status, count) = receiver.await.map_err(|_| CtError::Unavailable)?;
        check(status).map(|()| count)
    }

    /// Starts a collection round as the Tree runs it: retires roots below
    /// `current`, lists the generations the host keeps and pins the oldest
    /// of them under `pin`.
    /// # Errors
    /// Returns the catalog's rejection or the first host failure; a round
    /// that failed holds no pin.
    pub async fn retain_roots(
        &self,
        tree_id: u64,
        current: u64,
        pin: (u64, u64),
    ) -> Result<RetainedRoots, CtError> {
        type Reply = oneshot::Sender<(i32, RetainedRoots)>;
        unsafe extern "C" fn completed(
            context: *mut c_void,
            status: i32,
            retired: u64,
            generations: *const u64,
            count: usize,
            pinned: u8,
        ) {
            let generations = if generations.is_null() {
                Vec::new()
            } else {
                std::slice::from_raw_parts(generations, count).to_vec()
            };
            let roots = RetainedRoots {
                retired,
                generations,
                pinned: pinned != 0,
            };
            let _ = Box::from_raw(context.cast::<Reply>()).send((status, roots));
        }
        let (sender, receiver) = oneshot::channel();
        let context = Box::into_raw(Box::new(sender)).cast::<c_void>();
        let status = unsafe {
            sys::ct_root_catalog_retain_roots_async_v1(
                self.ptr.as_ptr(),
                tree_id,
                current,
                pin.0,
                pin.1,
                completed,
                context,
            )
        };
        if status != 0 {
            unsafe { drop(Box::from_raw(context.cast::<Reply>())) };
            check(status)?;
        }
        let (status, roots) = receiver.await.map_err(|_| CtError::Unavailable)?;
        check(status).map(|()| roots)
    }

    /// Ends a collection round: releases the pin `retain_roots` took.
    /// # Errors
    /// Returns the catalog's rejection or the host's failure.
    pub async fn release_roots(&self, tree_id: u64, pin: (u64, u64)) -> Result<(), CtError> {
        type Reply = oneshot::Sender<i32>;
        unsafe extern "C" fn completed(context: *mut c_void, status: i32) {
            let _ = Box::from_raw(context.cast::<Reply>()).send(status);
        }
        let (sender, receiver) = oneshot::channel();
        let context = Box::into_raw(Box::new(sender)).cast::<c_void>();
        let status = unsafe {
            sys::ct_root_catalog_release_roots_async_v1(
                self.ptr.as_ptr(),
                tree_id,
                pin.0,
                pin.1,
                completed,
                context,
            )
        };
        if status != 0 {
            unsafe { drop(Box::from_raw(context.cast::<Reply>())) };
            check(status)?;
        }
        check(receiver.await.map_err(|_| CtError::Unavailable)?)
    }

    /// Lists the generations whose root the host still retains, through the
    /// native catalog as a collection calls it: ascending, above `after`, at
    /// most `limit`. Fewer than `limit` ends the list.
    /// # Errors
    /// Returns the catalog's rejection, the host's failure, or corruption
    /// when the host's answer breaks the order, the cursor or the limit.
    pub async fn retained_generations(
        &self,
        tree_id: u64,
        after: u64,
        limit: u32,
    ) -> Result<Vec<u64>, CtError> {
        type Reply = oneshot::Sender<(i32, Vec<u64>)>;
        unsafe extern "C" fn completed(
            context: *mut c_void,
            status: i32,
            generations: *const u64,
            count: usize,
        ) {
            let listed = if generations.is_null() {
                Vec::new()
            } else {
                std::slice::from_raw_parts(generations, count).to_vec()
            };
            let _ = Box::from_raw(context.cast::<Reply>()).send((status, listed));
        }
        let (sender, receiver) = oneshot::channel();
        let context = Box::into_raw(Box::new(sender)).cast::<c_void>();
        let status = unsafe {
            sys::ct_root_catalog_list_generations_async_v1(
                self.ptr.as_ptr(),
                tree_id,
                after,
                limit,
                completed,
                context,
            )
        };
        if status != 0 {
            unsafe { drop(Box::from_raw(context.cast::<Reply>())) };
            check(status)?;
        }
        let (status, generations) = receiver.await.map_err(|_| CtError::Unavailable)?;
        check(status).map(|()| generations)
    }
}

struct CountReply {
    context: usize,
    complete: sys::ct_catalog_count_complete,
    active: bool,
}

impl CountReply {
    fn finish(mut self, result: Result<u64, CtError>) {
        self.active = false;
        let (status, count) = match result {
            Ok(count) => (0, count),
            Err(error) => (error_code(error), 0),
        };
        unsafe { (self.complete)(self.context as *mut c_void, status, count) };
    }
}

impl Drop for CountReply {
    fn drop(&mut self) {
        if self.active {
            unsafe { (self.complete)(self.context as *mut c_void, -6, 0) };
        }
    }
}

pub(super) fn callbacks() -> sys::ct_root_catalog_retention_async_callbacks {
    sys::ct_root_catalog_retention_async_callbacks {
        version: 1,
        struct_bytes: std::mem::size_of::<sys::ct_root_catalog_retention_async_callbacks>() as u32,
        reclaim_before: Some(reclaim_before),
        list_generations: Some(list_generations),
        pin_generation: Some(pin_generation),
        unpin_generation: Some(unpin_generation),
        retired_roots: Some(retired_roots),
        load_retiring_root: Some(load_retiring_root),
        forget_roots: Some(forget_roots),
    }
}

/// The wire form of a generation list: consecutive little-endian values. An
/// empty list has no blob.
fn encode(generations: &[u64]) -> Option<Vec<u8>> {
    (!generations.is_empty()).then(|| {
        generations
            .iter()
            .flat_map(|generation| generation.to_le_bytes())
            .collect()
    })
}

unsafe extern "C" fn reclaim_before(
    context: *mut c_void,
    tree: u64,
    generation: u64,
    complete: sys::ct_catalog_count_complete,
    completion_context: *mut c_void,
) -> i32 {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let Some(context) = context.cast::<CatalogContext>().as_ref() else {
            return -2;
        };
        let Some(runtime) = context.runtime.as_ref() else {
            return -8;
        };
        let store = context.store.clone();
        let reply = CountReply {
            context: completion_context as usize,
            complete,
            active: true,
        };
        // Once the guard owns the context, cancellation or a spawn panic also
        // completes it. Submission is accepted even if the future is dropped.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.spawn(async move {
                let result = store.reclaim_before_async(tree, generation).await;
                reply.finish(result);
            })
        }));
        0
    }))
    .unwrap_or(-6)
}

unsafe extern "C" fn list_generations(
    context: *mut c_void,
    tree: u64,
    after: u64,
    limit: u32,
    complete: sys::ct_catalog_blob_complete,
    completion_context: *mut c_void,
) -> i32 {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let Some(context) = context.cast::<CatalogContext>().as_ref() else {
            return -2;
        };
        let Some(runtime) = context.runtime.as_ref() else {
            return -8;
        };
        if limit == 0 || limit > sys::CT_ROOT_GENERATION_LIST_MAX {
            return -2;
        }
        let store = context.store.clone();
        let reply = BlobReply::new(completion_context, complete);
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.spawn(async move {
                let result = store.list_generations_async(tree, after, limit).await;
                reply.finish_list(result.map(|generations| encode(&generations)));
            })
        }));
        0
    }))
    .unwrap_or(-6)
}

unsafe extern "C" fn pin_generation(
    context: *mut c_void,
    tree: u64,
    high: u64,
    low: u64,
    generation: u64,
    complete: sys::ct_catalog_status_complete,
    completion_context: *mut c_void,
) -> i32 {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let Some(context) = context.cast::<CatalogContext>().as_ref() else {
            return -2;
        };
        let Some(runtime) = context.runtime.as_ref() else {
            return -8;
        };
        let store = context.store.clone();
        let reply = StatusReply::new(completion_context, complete);
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.spawn(async move {
                let result = store.pin_generation_async(tree, high, low, generation).await;
                reply.finish(result);
            })
        }));
        0
    }))
    .unwrap_or(-6)
}

unsafe extern "C" fn unpin_generation(
    context: *mut c_void,
    tree: u64,
    high: u64,
    low: u64,
    complete: sys::ct_catalog_status_complete,
    completion_context: *mut c_void,
) -> i32 {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let Some(context) = context.cast::<CatalogContext>().as_ref() else {
            return -2;
        };
        let Some(runtime) = context.runtime.as_ref() else {
            return -8;
        };
        let store = context.store.clone();
        let reply = StatusReply::new(completion_context, complete);
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.spawn(async move {
                let result = store.unpin_generation_async(tree, high, low).await;
                reply.finish(result);
            })
        }));
        0
    }))
    .unwrap_or(-6)
}

unsafe extern "C" fn retired_roots(
    context: *mut c_void,
    tree: u64,
    complete: sys::ct_catalog_blob_complete,
    completion_context: *mut c_void,
) -> i32 {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let Some(context) = context.cast::<CatalogContext>().as_ref() else {
            return -2;
        };
        let Some(runtime) = context.runtime.as_ref() else {
            return -8;
        };
        let store = context.store.clone();
        let reply = BlobReply::new(completion_context, complete);
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.spawn(async move {
                let result = store.retired_roots_async(tree).await;
                reply.finish_list(result.map(|(first, end)| encode(&[first, end])));
            })
        }));
        0
    }))
    .unwrap_or(-6)
}

unsafe extern "C" fn load_retiring_root(
    context: *mut c_void,
    tree: u64,
    generation: u64,
    complete: sys::ct_catalog_blob_complete,
    completion_context: *mut c_void,
) -> i32 {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let Some(context) = context.cast::<CatalogContext>().as_ref() else {
            return -2;
        };
        let Some(runtime) = context.runtime.as_ref() else {
            return -8;
        };
        let store = context.store.clone();
        let reply = BlobReply::new(completion_context, complete);
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.spawn(async move {
                let result = store.load_retiring_root_async(tree, generation).await;
                reply.finish(result);
            })
        }));
        0
    }))
    .unwrap_or(-6)
}

unsafe extern "C" fn forget_roots(
    context: *mut c_void,
    tree: u64,
    before: u64,
    complete: sys::ct_catalog_count_complete,
    completion_context: *mut c_void,
) -> i32 {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let Some(context) = context.cast::<CatalogContext>().as_ref() else {
            return -2;
        };
        let Some(runtime) = context.runtime.as_ref() else {
            return -8;
        };
        let store = context.store.clone();
        let reply = CountReply {
            context: completion_context as usize,
            complete,
            active: true,
        };
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.spawn(async move {
                let result = store.forget_roots_async(tree, before).await;
                reply.finish(result);
            })
        }));
        0
    }))
    .unwrap_or(-6)
}
