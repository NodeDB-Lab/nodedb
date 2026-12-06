// SPDX-License-Identifier: BUSL-1.1

//! Post-apply work that runs on its own task until it ends or the node shuts
//! down.
//!
//! The work holds the node state, and a core dispatch waits for its answer up
//! to the dispatch deadline. A node that shuts down can stop routing answers
//! before a core replies. A task left waiting then keeps the node state, and
//! the catalog file lock with it, for that whole deadline.
//!
//! Only work that boot restores runs here, from the catalog or from a WAL
//! record the dropped work holds: shutdown drops it where it stands. One case
//! is not restored: a vector parameter change whose `SetParams` wait outlived
//! the dispatch deadline loses the reshape of a checkpointed index. The vector
//! install files a report for it.

use std::future::Future;

use crate::control::shutdown::ShutdownReceiver;

/// Spawn `work` and drop it when `shutdown` is signalled.
pub fn spawn_until_shutdown<F>(shutdown: ShutdownReceiver, work: F)
where
    F: Future<Output = ()> + Send + 'static,
{
    tokio::spawn(run_until_shutdown(shutdown, work));
}

/// Run `work` on the current task and drop it when `shutdown` is signalled.
pub async fn run_until_shutdown<F>(shutdown: ShutdownReceiver, work: F)
where
    F: Future<Output = ()>,
{
    until_shutdown(shutdown, work).await;
}

/// The output of `work`, or `None` when `shutdown` was signalled first.
pub async fn until_shutdown<F>(mut shutdown: ShutdownReceiver, work: F) -> Option<F::Output>
where
    F: Future,
{
    tokio::select! {
        biased;
        () = shutdown.wait_cancelled() => None,
        output = work => Some(output),
    }
}
