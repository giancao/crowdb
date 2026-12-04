// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Local Tree byte offsets are translated through one durable instance's block table.
use super::PageStore;
use crate::{error::check, sys};
use crowdb_common::local_disk::{InstanceId, LocalStore::Tree, LocalVolume};
use std::{
    ffi::c_void,
    io,
    ptr::NonNull,
    sync::{Arc, Mutex, MutexGuard},
    time::{SystemTime, UNIX_EPOCH},
};

#[repr(C)]
struct Callbacks {
    context: *mut c_void,
    release: unsafe extern "C" fn(*mut c_void),
    write: unsafe extern "C" fn(*mut c_void, u64, *const u8, usize) -> i32,
    read: unsafe extern "C" fn(*mut c_void, u64, *mut u8, usize, *mut usize) -> i32,
    sync: unsafe extern "C" fn(*mut c_void) -> i32,
    size: unsafe extern "C" fn(*mut c_void) -> u64,
    next_block: unsafe extern "C" fn(*mut c_void, u64) -> u64,
    delete_block: unsafe extern "C" fn(*mut c_void, u32) -> i32,
}
extern "C" {
    fn ct_page_store_open_local(
        medium: *const Callbacks,
        iu: u32,
        block_bytes: u64,
        out: *mut *mut sys::ct_page_store,
    ) -> i32;
    fn ct_local_empty_commits(iu: u32, output: *mut u8, bytes: usize) -> i32;
}

const FORMAT: &[u8] = b"TREE1";
struct Medium {
    _writer: Arc<()>,
    volume: Arc<Mutex<LocalVolume>>,
    id: InstanceId,
    bytes: u64,
    iu: u32,
}
fn now_ms() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
    )
    .unwrap_or(u64::MAX)
}
fn guard(v: &Mutex<LocalVolume>) -> io::Result<MutexGuard<'_, LocalVolume>> {
    v.lock()
        .map_err(|_| io::Error::other("local volume owner stopped"))
}
fn result(r: io::Result<()>) -> i32 {
    match r {
        Ok(()) => 0,
        Err(e) => match e.kind() {
            io::ErrorKind::NotFound => -1,
            io::ErrorKind::InvalidData => -3,
            io::ErrorKind::WouldBlock => -8,
            io::ErrorKind::OutOfMemory => -7,
            kind if kind == crowdb_common::local_disk::no_space().kind() => -7,
            _ => -4,
        },
    }
}
impl Medium {
    fn size(&self, v: &LocalVolume) -> io::Result<u64> {
        match v.last_binding(Tree, self.id)? {
            Some(k) => k
                .checked_add(1)
                .and_then(|end| end.checked_mul(self.bytes))
                .ok_or_else(|| io::Error::other("Tree logical address overflow")),
            None => Ok(0),
        }
    }
    fn check(&self, off: u64, n: usize) -> io::Result<()> {
        let iu = u64::from(self.iu);
        if (off & (iu - 1)) != 0 || ((n as u64) & (iu - 1)) != 0 || off.checked_add(n as u64).is_none() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(())
    }
    fn write(&self, mut off: u64, mut buf: &[u8]) -> io::Result<()> {
        self.check(off, buf.len())?;
        while !buf.is_empty() {
            let key = off / self.bytes;
            if key > u64::from(u32::MAX) {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            let local = off % self.bytes;
            let len = (self.bytes - local).min(buf.len() as u64) as usize;
            let block = {
                let mut v = guard(&self.volume)?;
                match v.binding(Tree, self.id, key) {
                    Ok(b) => b,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {
                        v.allocate(Tree, self.id, key, 1, self.id.creation, now_ms())?
                    }
                    Err(e) => return Err(e),
                }
            };
            block.write_at(local, &buf[..len])?;
            off += len as u64;
            buf = &buf[len..];
        }
        Ok(())
    }
    fn read(&self, mut off: u64, buf: &mut [u8]) -> io::Result<usize> {
        self.check(off, buf.len())?;
        let n = self
            .size(&*guard(&self.volume)?)?
            .saturating_sub(off)
            .min(buf.len() as u64) as usize;
        let mut buf = &mut buf[..n];
        while !buf.is_empty() {
            let local = off % self.bytes;
            let len = (self.bytes - local).min(buf.len() as u64) as usize;
            let block = guard(&self.volume)?.binding(Tree, self.id, off / self.bytes);
            match block {
                Ok(b) => b.read_at(local, &mut buf[..len])?,
                Err(e) if e.kind() == io::ErrorKind::NotFound => buf[..len].fill(0),
                Err(e) => return Err(e),
            }
            off += len as u64;
            buf = &mut buf[len..];
        }
        Ok(n)
    }
    fn delete(&self, key: u32) -> io::Result<()> {
        if u64::from(key) * self.bytes < 2 * u64::from(self.iu.max(4096)) {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let mut v = guard(&self.volume)?;
        let rev = v.binding(Tree, self.id, u64::from(key))?.info().revision;
        v.release(Tree, self.id, u64::from(key), rev)
    }
}
unsafe extern "C" fn release(p: *mut c_void) {
    drop(unsafe { Box::from_raw(p.cast::<Medium>()) });
}
unsafe extern "C" fn write(p: *mut c_void, off: u64, buf: *const u8, len: usize) -> i32 {
    if len == 0 {
        return 0;
    }
    result(unsafe { &*p.cast::<Medium>() }.write(off, unsafe { std::slice::from_raw_parts(buf, len) }))
}
unsafe extern "C" fn read(p: *mut c_void, off: u64, buf: *mut u8, len: usize, got: *mut usize) -> i32 {
    unsafe {
        *got = 0;
    }
    if len == 0 {
        return 0;
    }
    result(
        unsafe { &*p.cast::<Medium>() }
            .read(off, unsafe { std::slice::from_raw_parts_mut(buf, len) })
            .map(|n| unsafe {
                *got = n;
            }),
    )
}
unsafe extern "C" fn sync(p: *mut c_void) -> i32 {
    result(guard(&unsafe { &*p.cast::<Medium>() }.volume).and_then(|v| v.sync()))
}
unsafe extern "C" fn size(p: *mut c_void) -> u64 {
    let m = unsafe { &*p.cast::<Medium>() };
    guard(&m.volume).and_then(|v| m.size(&v)).unwrap_or(0)
}
unsafe extern "C" fn next(p: *mut c_void, first: u64) -> u64 {
    let m = unsafe { &*p.cast::<Medium>() };
    guard(&m.volume)
        .and_then(|v| v.next_binding(Tree, m.id, first))
        .ok()
        .flatten()
        .unwrap_or(u64::MAX)
}
unsafe extern "C" fn delete(p: *mut c_void, key: u32) -> i32 {
    result(unsafe { &*p.cast::<Medium>() }.delete(key))
}

impl PageStore {
    /// Open the exact local Tree incarnation; optionally initialize a new
    /// instance with two independently framed empty commits before publishing it.
    pub fn open_local_volume(
        volume: Arc<Mutex<LocalVolume>>,
        id: InstanceId,
        create: bool,
    ) -> io::Result<Self> {
        let mut v = guard(&volume)?;
        let iu = v.alignment();
        let bytes = v.block_size();
        if iu < 512 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Tree needs a sector of at least 512 bytes",
            ));
        }
        match v.state(Tree, id) {
            Ok((_, s)) if s == FORMAT => {}
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "unexpected local Tree format",
                ))
            }
            Err(e) if create && e.kind() == io::ErrorKind::NotFound => {
                let size = usize::try_from(2 * u64::from(iu.max(4096)) + 2 * u64::from(iu))
                    .map_err(io::Error::other)?;
                let mut data = vec![0; size];
                check(unsafe { ct_local_empty_commits(iu, data.as_mut_ptr(), size) })
                    .map_err(io::Error::other)?;
                v.create_with_data(Tree, id, FORMAT, &data, now_ms())?;
            }
            Err(e) => return Err(e),
        }
        // An archive remains inspectable. Only the current Tree may be opened for writing.
        v.binding(Tree, id, 0)?;
        let writer = v.claim_writer(Tree, id)?;
        drop(v);
        let owner = Box::new(Medium {
            _writer: writer,
            volume,
            id,
            bytes,
            iu,
        });
        let ops = Callbacks {
            context: Box::into_raw(owner).cast(),
            release,
            write,
            read,
            sync,
            size,
            next_block: next,
            delete_block: delete,
        };
        let mut out = std::ptr::null_mut();
        if let Err(e) = check(unsafe { ct_page_store_open_local(&ops, iu, bytes, &mut out) }) {
            unsafe {
                release(ops.context);
            }
            return Err(io::Error::new(io::ErrorKind::InvalidData, e));
        }
        Ok(Self {
            ptr: NonNull::new(out).ok_or_else(|| io::Error::other("missing local page store"))?,
            chunk_catalog: None,
        })
    }
}
