// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Read a private credential file from the descriptor validated by the caller.

use std::fs::OpenOptions;
use std::io::{self, Read};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::Path;

/// # Errors
/// Rejects a symlink, a nonregular or nonprivate file, oversized data and invalid UTF-8.
pub fn read_private_text(path: &Path, limit: u64) -> io::Result<String> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.permissions().mode() & 0o777 != 0o600 || metadata.len() > limit {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "credential file must be a bounded mode-0600 regular file",
        ));
    }
    let mut value = String::new();
    file.take(limit.saturating_add(1)).read_to_string(&mut value)?;
    if value.len() as u64 > limit {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "credential file exceeds size bound",
        ));
    }
    Ok(value)
}
