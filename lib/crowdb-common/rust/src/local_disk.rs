// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Fixed intervals on a pre-sized file image or a Linux block device.
//! The host opens a medium once and gives these handles to its local stores.

use rustix::fs::{flock, FlockOperation};
use std::fs::{File, OpenOptions};
use std::io::{self, Seek, SeekFrom};
use std::ops::Range;
use std::os::unix::fs::{FileExt, FileTypeExt};
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

mod arena;
mod descriptor;
mod layout;
mod radix;
mod volume;
use arena::Reference;
pub use volume::{BindingInfo, BoundBlocks, InstanceId, LocalStore, LocalVolume};
mod pool;
pub use pool::{BlockExtent, LocalBlockPool};

#[cfg(feature = "test-util")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiskEvent {
    BeforeWrite(u64, usize),
    BeforeSync,
    AfterSync,
}

#[cfg(feature = "test-util")]
type IoHook = Arc<dyn Fn(DiskEvent) -> io::Result<()> + Send + Sync>;

#[derive(Clone)]
pub struct LocalDiskRange {
    medium: Arc<File>,
    start: u64,
    length: u64,
    alignment: u32,
    is_block_device: bool,
    writable: bool,
    allocator_claim: Arc<AtomicBool>,
    #[cfg(feature = "test-util")]
    hook: Arc<std::sync::RwLock<Option<IoHook>>>,
}

#[derive(Debug)]
struct PoolFull;
impl std::fmt::Display for PoolFull {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("local block pool has no allocatable space")
    }
}
impl std::error::Error for PoolFull {}

/// A finite-pool allocation was refused before publishing the requested binding.
#[must_use]
pub fn no_space() -> io::Error {
    io::Error::new(io::Error::from_raw_os_error(libc::ENOSPC).kind(), PoolFull)
}

/// Distinguish allocator backpressure from an ENOSPC returned by actual device I/O.
#[must_use]
pub fn allocation_refused(error: &io::Error) -> bool {
    error
        .get_ref()
        .is_some_and(<dyn std::error::Error + Send + Sync>::is::<PoolFull>)
}

/// Opens the whole medium exclusively for a writer, or shared for inspection.
/// Returns handles in configuration order. No bytes are written on open.
///
/// # Errors
/// Rejects an in-use medium, unsupported geometry, overlapping intervals,
/// and any interval extending beyond the existing medium.
pub fn open_local_disk(
    path: &Path,
    ranges: &[Range<u64>],
    alignment: u32,
    writable: bool,
) -> io::Result<Vec<LocalDiskRange>> {
    if ranges.is_empty() || !alignment.is_power_of_two() {
        return Err(invalid("an interval and power-of-two I/O alignment are required"));
    }
    let mut options = OpenOptions::new();
    options.read(true).write(writable);
    // On Linux O_EXCL on a block device also excludes mounted/in-use media.
    // Without O_CREAT it does not create or truncate a regular file.
    #[cfg(target_os = "linux")]
    if writable {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_EXCL);
    }
    let mut medium = options.open(path)?;
    flock(
        &medium,
        if writable {
            FlockOperation::NonBlockingLockExclusive
        } else {
            FlockOperation::NonBlockingLockShared
        },
    )?;
    let kind = medium.metadata()?.file_type();
    let block = kind.is_block_device();
    if block {
        #[cfg(target_os = "linux")]
        {
            let sector = rustix::fs::ioctl_blksszget(&medium)?;
            if !sector.is_power_of_two() || alignment % sector != 0 {
                return Err(invalid(
                    "I/O alignment must be a multiple of the device sector size",
                ));
            }
        }
        #[cfg(not(target_os = "linux"))]
        return Err(io::ErrorKind::Unsupported.into());
    } else if !kind.is_file() {
        return Err(invalid("expected a regular image file or block device"));
    }
    let capacity = medium.seek(SeekFrom::End(0))?;
    let unit = u64::from(alignment);
    let mut ordered = ranges.to_vec();
    ordered.sort_unstable_by_key(|range| range.start);
    let mut end = 0;
    for range in ordered {
        if range.start >= range.end
            || range.end > capacity
            || range.start < end
            || range.start % unit != 0
            || range.end % unit != 0
        {
            return Err(invalid("invalid disk interval bounds or alignment"));
        }
        end = range.end;
    }
    let medium = Arc::new(medium);
    Ok(ranges
        .iter()
        .map(|range| LocalDiskRange {
            medium: medium.clone(),
            start: range.start,
            length: range.end - range.start,
            alignment,
            is_block_device: block,
            writable,
            allocator_claim: Arc::new(AtomicBool::new(false)),
            #[cfg(feature = "test-util")]
            hook: Arc::default(),
        })
        .collect())
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

impl LocalDiskRange {
    #[cfg(feature = "test-util")]
    pub fn set_io_hook_for_tests(&self, hook: Option<IoHook>) {
        *self
            .hook
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = hook;
    }
    #[cfg(feature = "test-util")]
    fn event(&self, e: DiskEvent) -> io::Result<()> {
        let hook = self
            .hook
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some(hook) = hook {
            hook(e)?;
        }
        Ok(())
    }

    #[must_use]
    pub fn capacity(&self) -> u64 {
        self.length
    }

    #[must_use]
    pub fn alignment(&self) -> u32 {
        self.alignment
    }

    fn address(&self, offset: u64, bytes: usize) -> io::Result<u64> {
        let bytes = u64::try_from(bytes).map_err(|_| invalid("I/O length overflow"))?;
        let unit = u64::from(self.alignment);
        if offset % unit != 0
            || bytes % unit != 0
            || offset.checked_add(bytes).map_or(true, |end| end > self.length)
        {
            return Err(invalid("I/O is unaligned or outside the disk interval"));
        }
        Ok(self.start + offset)
    }

    /// Reads an entire aligned window.
    /// # Errors
    /// A short completion on a fixed medium is a read failure.
    pub fn read_at(&self, offset: u64, data: &mut [u8]) -> io::Result<()> {
        let address = self.address(offset, data.len())?;
        if self.medium.read_at(data, address)? != data.len() {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        Ok(())
    }

    /// Writes an entire aligned window.
    /// # Errors
    /// Returns I/O errors and short completions to the caller.
    pub fn write_at(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        let address = self.address(offset, data.len())?;
        #[cfg(feature = "test-util")]
        self.event(DiskEvent::BeforeWrite(offset, data.len()))?;
        if self.medium.write_at(data, address)? != data.len() {
            return Err(io::ErrorKind::WriteZero.into());
        }
        Ok(())
    }

    /// Waits for all preceding writes to this medium to become durable.
    /// # Errors
    /// Propagates the kernel's flush status.
    pub fn sync(&self) -> io::Result<()> {
        #[cfg(feature = "test-util")]
        self.event(DiskEvent::BeforeSync)?;
        if self.is_block_device {
            self.medium.sync_all()?;
        } else {
            self.medium.sync_data()?;
        }
        #[cfg(feature = "test-util")]
        self.event(DiskEvent::AfterSync)?;
        Ok(())
    }
}
