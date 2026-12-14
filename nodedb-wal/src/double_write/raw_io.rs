// SPDX-License-Identifier: Apache-2.0

//! Aligned-buffer helpers shared by the double-write write and recovery paths.

use std::fs::File;

use crate::align::AlignedBuf;
use crate::error::{Result, WalError};

/// Fill the unwritten tail of `buf` with zero bytes so an O_DIRECT write of
/// the entire aligned slot does not leak stale buffer contents to disk.
pub(crate) fn zero_tail(buf: &mut AlignedBuf) {
    let written = buf.len();
    let cap = buf.capacity();
    if written < cap {
        // SAFETY: `as_mut_ptr` is valid for `capacity` bytes; we write only
        // the uninitialized tail between `written..capacity`.
        unsafe {
            std::ptr::write_bytes(buf.as_mut_ptr().add(written), 0, cap - written);
        }
    }
}

/// View the entire allocated capacity of `buf` as a byte slice. Requires
/// that the caller has zeroed any unwritten tail (see `zero_tail`).
pub(crate) fn full_capacity_slice(buf: &AlignedBuf) -> &[u8] {
    // SAFETY: AlignedBuf guarantees `as_ptr` points to `capacity()` valid
    // bytes (alloc_zeroed) for the lifetime of the buffer.
    unsafe { std::slice::from_raw_parts(buf.as_ptr(), buf.capacity()) }
}

/// View the entire allocated capacity of `buf` as a mutable byte slice.
pub(crate) fn full_capacity_slice_mut(buf: &mut AlignedBuf) -> &mut [u8] {
    // SAFETY: AlignedBuf guarantees `as_mut_ptr` points to `capacity()` valid
    // bytes for the lifetime of the buffer.
    unsafe { std::slice::from_raw_parts_mut(buf.as_mut_ptr(), buf.capacity()) }
}

/// `pread`-retry helper that fills `buf` or fails on EOF or I/O error.
pub(crate) fn pread_exact(file: &File, buf: &mut [u8], offset: u64) -> Result<()> {
    use std::os::unix::io::AsRawFd as _;
    let fd = file.as_raw_fd();
    let mut remaining = buf;
    let mut read_offset = offset;
    while !remaining.is_empty() {
        // SAFETY: `remaining` is a live mutable slice of `remaining.len()`
        // bytes and `fd` is owned by the borrowed `file`.
        let n = unsafe {
            libc::pread(
                fd,
                remaining.as_mut_ptr() as *mut libc::c_void,
                remaining.len(),
                read_offset as libc::off_t,
            )
        };
        if n < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(WalError::Io(err));
        }
        if n == 0 {
            return Err(WalError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "unexpected EOF while reading double-write buffer",
            )));
        }
        let n = n as usize;
        remaining = &mut remaining[n..];
        read_offset += n as u64;
    }
    Ok(())
}

/// `pwrite`-retry helper that handles short writes.
pub(crate) fn pwrite_all(file: &File, data: &[u8], offset: u64) -> Result<()> {
    use std::os::unix::io::AsRawFd as _;
    let fd = file.as_raw_fd();
    let mut remaining = data;
    let mut write_offset = offset;
    while !remaining.is_empty() {
        // SAFETY: `remaining` is a live slice of `remaining.len()` bytes
        // and `fd` is owned by the borrowed `file`.
        let n = unsafe {
            libc::pwrite(
                fd,
                remaining.as_ptr() as *const libc::c_void,
                remaining.len(),
                write_offset as libc::off_t,
            )
        };
        if n < 0 {
            return Err(WalError::Io(std::io::Error::last_os_error()));
        }
        let n = n as usize;
        remaining = &remaining[n..];
        write_offset += n as u64;
    }
    Ok(())
}
