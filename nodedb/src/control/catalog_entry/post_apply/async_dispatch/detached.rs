// SPDX-License-Identifier: BUSL-1.1

//! Post-apply work that runs on its own task until it ends or the node shuts
//! down.
//!
//! The work holds the node state, and a core dispatch waits for its answer up
//! to the dispatch deadline. A node that shuts down routes no more answers, so
//! a task left waiting keeps the node state, and the catalog file lock with
//! it, for that whole deadline.
//!
//! Only work that boot rebuilds from the catalog runs here: shutdown drops it
//! where it stands.

use std::future::Future;

use crate::control::shutdown::ShutdownReceiver;

/// Spawn `work` and drop it when `shutdown` is signalled.
pub fn spawn_until_shutdown<F>(mut shutdown: ShutdownReceiver, work: F)
where
    F: Future<Output = ()> + Send + 'static,
{
    tokio::spawn(async move {
        tokio::select! {
            biased;
            () = shutdown.wait_cancelled() => {}
            () = work => {}
        }
    });
}
