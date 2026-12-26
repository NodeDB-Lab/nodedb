// SPDX-License-Identifier: BUSL-1.1

//! The wait of a ring that runs one operation at a time.

use io_uring::IoUring;

/// Submit the queued operation and wait for its completion. Returns the
/// result the kernel reported: a byte count, or a negated errno.
///
/// The ring holds exactly one operation, queued by the caller.
///
/// An error means the kernel can still use the operation's buffer, or gets it
/// at the next submit. The caller never frees or reuses that buffer, and never
/// enters the ring again.
pub(super) fn wait_one(ring: &mut IoUring) -> std::io::Result<i32> {
    wait_one_with(ring, |ring| ring.submit_and_wait(1))
}

/// [`wait_one`] over `enter`, the call that submits and waits.
///
/// Only a completion ends the wait. A signal can end the kernel's wait after
/// it took the operation. `io_uring_enter` then returns the submitted count,
/// not `EINTR`, with no completion ready.
fn wait_one_with(
    ring: &mut IoUring,
    mut enter: impl FnMut(&mut IoUring) -> std::io::Result<usize>,
) -> std::io::Result<i32> {
    loop {
        match enter(ring) {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
        if let Some(cqe) = ring.completion().next() {
            return Ok(cqe.result());
        }
    }
}

/// Point the ring's descriptor at `/dev/null`, so every later enter fails.
#[cfg(test)]
pub(super) fn break_ring(ring: &IoUring) {
    use std::os::unix::io::AsRawFd;
    let null = std::fs::File::open("/dev/null").unwrap();
    // SAFETY: both descriptors are open, and the ring still owns its number.
    assert!(unsafe { libc::dup2(null.as_raw_fd(), ring.as_raw_fd()) } >= 0);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ring_with_nop() -> IoUring {
        let mut ring = IoUring::new(4).unwrap();
        let nop = io_uring::opcode::Nop::new().build();
        // SAFETY: Nop references no memory.
        unsafe { ring.submission().push(&nop).unwrap() };
        ring
    }

    #[test]
    fn a_wait_that_ends_with_no_completion_runs_again() {
        let mut ring = ring_with_nop();
        let mut calls = 0;
        let result = wait_one_with(&mut ring, |ring| {
            calls += 1;
            match calls {
                1 => Ok(1),
                2 => Err(std::io::ErrorKind::Interrupted.into()),
                _ => ring.submit_and_wait(1),
            }
        });
        assert_eq!(result.unwrap(), 0);
        assert_eq!(calls, 3);
    }

    #[test]
    fn a_wait_the_kernel_refuses_is_an_error() {
        let mut ring = ring_with_nop();
        break_ring(&ring);
        assert!(wait_one(&mut ring).is_err());
    }
}
