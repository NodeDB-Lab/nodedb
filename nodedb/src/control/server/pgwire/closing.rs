// SPDX-License-Identifier: BUSL-1.1

//! Final close of a connection that an error ended.
//!
//! The write side is already shut down. A socket dropped with unread input
//! makes the kernel send RST, and RST can discard the error before the client
//! reads it. A detached task therefore reads and discards raw bytes, which are
//! never decoded as messages. The connection task ends at once, so it holds no
//! connection slot, permit or session row while this runs.

use std::time::Duration;

use tokio::io::AsyncRead;
use tokio::sync::Semaphore;

/// Longest time a closing socket stays open.
const DRAIN_DEADLINE: Duration = Duration::from_secs(2);
/// Closing sockets held at once. A socket over this bound is dropped at once.
const MAX_DRAINING: usize = 256;

static DRAINING: Semaphore = Semaphore::const_new(MAX_DRAINING);

/// Discard input from `stream` until EOF or the deadline, then drop it.
pub(super) fn drain_and_drop<S>(mut stream: S)
where
    S: AsyncRead + Send + Unpin + 'static,
{
    let Ok(permit) = DRAINING.try_acquire() else {
        return;
    };
    tokio::spawn(async move {
        let _permit = permit;
        let mut discard = tokio::io::sink();
        let copy = tokio::io::copy(&mut stream, &mut discard);
        // EOF, a read error and the deadline all end in the same drop.
        let _ = tokio::time::timeout(DRAIN_DEADLINE, copy).await;
    });
}
