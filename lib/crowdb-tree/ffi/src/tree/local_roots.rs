// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{check, sys, Config, Crowdbtree, CtError};
use std::ffi::c_void;

/// A retained root from the published Local catalog.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LocalRootInfo {
    pub snapshot_seq: u64,
    pub last_applied_slot: u64,
    pub commit_time_ms: u64,
}

unsafe extern "C" fn visit(
    context: *mut c_void,
    snapshot_seq: u64,
    last_applied_slot: u64,
    commit_time_ms: u64,
) {
    // ct_list_local_roots calls this on the calling thread before returning.
    let rows = unsafe { &mut *context.cast::<Vec<LocalRootInfo>>() };
    rows.push(LocalRootInfo {
        snapshot_seq,
        last_applied_slot,
        commit_time_ms,
    });
}

impl Crowdbtree {
    /// Retain the memory medium across an explicit replica restart.
    ///
    /// # Errors
    /// Returns an error for a non-memory store.
    pub fn retain_mem_page_store(&self) -> Result<crate::PageStore, CtError> {
        let mut out = std::ptr::null_mut();
        check(unsafe { sys::ct_retain_mem_page_store(self.as_ptr(), &mut out) })?;
        Ok(crate::PageStore {
            ptr: std::ptr::NonNull::new(out).ok_or(CtError::Internal)?,
            chunk_catalog: None,
        })
    }

    /// List a stopped Local Tree's published catalog, oldest root first.
    ///
    /// # Errors
    /// Returns the storage or catalog verification error.
    pub fn list_local_roots(config: &Config) -> Result<Vec<LocalRootInfo>, CtError> {
        let mut rows = Vec::new();
        Self::with_open_options(config, |options| {
            check(unsafe {
                sys::ct_list_local_roots(
                    options,
                    config
                        .runtime
                        .as_ref()
                        .map_or(std::ptr::null_mut(), |r| r.as_ptr()),
                    &config.runtime_binding.as_raw(),
                    visit,
                    std::ptr::from_mut(&mut rows).cast(),
                )
            })
        })?;
        Ok(rows)
    }

    /// Validate the specified retained root and its pages on a stopped Local Tree.
    ///
    /// # Errors
    /// Returns the lookup, storage, or graph verification error.
    pub fn check_local_root(config: &Config, sequence: u64) -> Result<(), CtError> {
        Self::with_open_options(config, |options| {
            check(unsafe {
                sys::ct_check_local_root(
                    options,
                    config
                        .runtime
                        .as_ref()
                        .map_or(std::ptr::null_mut(), |r| r.as_ptr()),
                    &config.runtime_binding.as_raw(),
                    sequence,
                )
            })
        })
    }

    /// List the retained roots of this running Tree under a catalog pin.
    ///
    /// # Errors
    /// Returns the catalog read or verification error.
    pub fn list_open_roots(&self) -> Result<Vec<LocalRootInfo>, CtError> {
        let mut rows = Vec::new();
        check(unsafe {
            sys::ct_list_open_roots(self.as_ptr(), visit, std::ptr::from_mut(&mut rows).cast())
        })?;
        Ok(rows)
    }

    /// Read and validate one retained root while the Tree continues serving.
    ///
    /// # Errors
    /// Returns a lookup or verification error.
    pub fn check_open_root(&self, sequence: u64) -> Result<(), CtError> {
        check(unsafe { sys::ct_check_open_root(self.as_ptr(), sequence) })
    }

    /// Verify and durably select the latest root. The caller must have exclusive
    /// access to the group's media, including across processes.
    ///
    /// # Errors
    /// Returns the lookup, verification, or durable publication error.
    pub fn set_latest_local_root(config: &Config, sequence: u64) -> Result<(), CtError> {
        Self::with_open_options(config, |options| {
            check(unsafe {
                sys::ct_set_latest_local_root(
                    options,
                    config
                        .runtime
                        .as_ref()
                        .map_or(std::ptr::null_mut(), |r| r.as_ptr()),
                    &config.runtime_binding.as_raw(),
                    sequence,
                )
            })
        })
    }
}
