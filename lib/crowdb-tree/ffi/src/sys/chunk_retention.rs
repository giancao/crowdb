// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{ct_catalog_blob_complete, ct_catalog_status_complete, ct_root_catalog};
use std::ffi::c_void;

/// The most generations one `list_generations` call may ask for.
pub const CT_ROOT_GENERATION_LIST_MAX: u32 = 256;

pub type ct_catalog_count_complete = unsafe extern "C" fn(*mut c_void, i32, u64);

#[repr(C)]
pub struct ct_root_catalog_retention_async_callbacks {
    pub version: u32,
    pub struct_bytes: u32,
    pub reclaim_before:
        Option<unsafe extern "C" fn(*mut c_void, u64, u64, ct_catalog_count_complete, *mut c_void) -> i32>,
    pub list_generations: Option<
        unsafe extern "C" fn(*mut c_void, u64, u64, u32, ct_catalog_blob_complete, *mut c_void) -> i32,
    >,
    pub pin_generation: Option<
        unsafe extern "C" fn(*mut c_void, u64, u64, u64, u64, ct_catalog_status_complete, *mut c_void) -> i32,
    >,
    pub unpin_generation: Option<
        unsafe extern "C" fn(*mut c_void, u64, u64, u64, ct_catalog_status_complete, *mut c_void) -> i32,
    >,
    pub retired_roots:
        Option<unsafe extern "C" fn(*mut c_void, u64, ct_catalog_blob_complete, *mut c_void) -> i32>,
    pub load_retiring_root:
        Option<unsafe extern "C" fn(*mut c_void, u64, u64, ct_catalog_blob_complete, *mut c_void) -> i32>,
    pub forget_roots:
        Option<unsafe extern "C" fn(*mut c_void, u64, u64, ct_catalog_count_complete, *mut c_void) -> i32>,
}

pub type ct_catalog_generations_complete = unsafe extern "C" fn(*mut c_void, i32, *const u64, usize);
pub type ct_catalog_round_complete = unsafe extern "C" fn(*mut c_void, i32, u64, *const u64, usize, u8);

extern "C" {
    pub fn ct_callback_root_catalog_set_retention_async_v1(
        catalog: *mut ct_root_catalog,
        callbacks: *const ct_root_catalog_retention_async_callbacks,
    ) -> i32;
    pub fn ct_root_catalog_reclaim_before_async_v1(
        catalog: *mut ct_root_catalog,
        tree: u64,
        generation: u64,
        complete: ct_catalog_count_complete,
        context: *mut c_void,
    ) -> i32;
    pub fn ct_root_catalog_list_generations_async_v1(
        catalog: *mut ct_root_catalog,
        tree: u64,
        after: u64,
        limit: u32,
        complete: ct_catalog_generations_complete,
        context: *mut c_void,
    ) -> i32;
    pub fn ct_root_catalog_retain_roots_async_v1(
        catalog: *mut ct_root_catalog,
        tree: u64,
        current: u64,
        pin_high: u64,
        pin_low: u64,
        complete: ct_catalog_round_complete,
        context: *mut c_void,
    ) -> i32;
    pub fn ct_root_catalog_release_roots_async_v1(
        catalog: *mut ct_root_catalog,
        tree: u64,
        pin_high: u64,
        pin_low: u64,
        complete: ct_catalog_status_complete,
        context: *mut c_void,
    ) -> i32;
}
