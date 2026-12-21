// SPDX-License-Identifier: BUSL-1.1

//! Garbage collection of snapshot chunks that no kept manifest lists.
//!
//! Bases share chunks, so deleting a base deletes only its manifest. A chunk
//! goes once no pin names it: neither a kept base nor a base in progress.

use std::sync::Arc;

use object_store::ObjectStore;
use tracing::info;

use super::pins::ColdPins;
use crate::storage::snapshot_writer::{delete_chunk, list_chunk_ids};

/// Delete every chunk in `store` that `pins` does not pin. Returns the number
/// deleted.
///
/// Each delete holds the read lock across its pin check and the delete. A
/// base pins its ids under the write lock before it checks the store, so a
/// chunk it relies on is either pinned first or deleted before it looks.
pub async fn collect_unreferenced_chunks(
    store: &Arc<dyn ObjectStore>,
    pins: &tokio::sync::RwLock<ColdPins>,
) -> crate::Result<u64> {
    let mut collected = 0;
    for id in list_chunk_ids(store).await? {
        let guard = pins.read().await;
        if guard.is_pinned(&id) {
            continue;
        }
        delete_chunk(store, &id).await?;
        drop(guard);
        collected += 1;
    }
    if collected > 0 {
        info!(collected, "snapshot chunks no kept base lists collected");
    }
    Ok(collected)
}

#[cfg(test)]
#[path = "chunk_gc_tests.rs"]
mod tests;
