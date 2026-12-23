// SPDX-License-Identifier: BUSL-1.1

//! The size cap of one metadata batch.
//!
//! A metadata entry travels to the followers inside one raft append RPC. An
//! entry the RPC frame cannot carry never replicates, and the metadata group
//! stalls behind it. One DDL statement or COMMIT that builds a batch, such as
//! `DROP USER` reassigning every owned object or `DROP TENANT` purging every
//! object of a tenant, is refused before it proposes anything once its
//! encoding passes [`MAX_METADATA_BATCH_BYTES`]. The cap is half the RPC
//! payload cap, which leaves room for the append framing and other entries.

use nodedb_cluster::{MetadataEntry, encode_entry};

/// The largest encoded metadata batch a statement may propose: 32 MiB.
pub(crate) const MAX_METADATA_BATCH_BYTES: usize = 32 * 1024 * 1024;

/// Refuse `entry` when its encoding passes [`MAX_METADATA_BATCH_BYTES`].
pub(crate) fn refuse_oversized_batch(entry: &MetadataEntry) -> crate::Result<()> {
    let encoded = encode_entry(entry).map_err(|e| crate::Error::Internal {
        detail: format!("metadata entry encode: {e}"),
    })?;
    check_batch_len(encoded.len())
}

/// Refuse a batch of `len` encoded bytes over [`MAX_METADATA_BATCH_BYTES`].
fn check_batch_len(len: usize) -> crate::Result<()> {
    if len <= MAX_METADATA_BATCH_BYTES {
        return Ok(());
    }
    Err(crate::Error::ExecutionLimitExceeded {
        detail: format!(
            "the metadata batch of this statement encodes to {len} bytes, over the \
             {MAX_METADATA_BATCH_BYTES}-byte limit of one metadata commit; nothing was \
             proposed. Split the work into smaller statements: reassign or drop the owned \
             objects in groups first, or commit the transaction's DDL in parts, then retry"
        ),
    })
}

#[cfg(test)]
#[path = "batch_size_tests.rs"]
mod tests;
