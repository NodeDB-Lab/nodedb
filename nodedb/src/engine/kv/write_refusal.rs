// SPDX-License-Identifier: BUSL-1.1

//! The refusals of a KV write the engine stores nothing for.
//!
//! A write-set part journals each stored row in one WAL record, so a KV row
//! holds its key and value together within [`MAX_ROW_IMAGE_BYTES`].

use nodedb_types::{MAX_ROW_IMAGE_BYTES, Surrogate};

use super::engine_write::UnboundKvWrite;

/// How many bytes of a key a refusal keeps to name its row.
const KEY_SHOWN_BYTES: usize = 256;

/// A KV row whose key and value together are over [`MAX_ROW_IMAGE_BYTES`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "KV row '{key}' of '{collection}' is {bytes} bytes, over the row limit of \
     {MAX_ROW_IMAGE_BYTES} bytes"
)]
pub struct KvRowTooLarge {
    pub collection: String,
    /// The start of the row's key, as text.
    pub key: String,
    /// The key and value lengths together.
    pub bytes: usize,
}

impl KvRowTooLarge {
    /// The refusal of a row storing `key` and `value` into `collection`, or
    /// `Ok` when the row is within the limit.
    pub fn check(collection: &str, key: &[u8], value: &[u8]) -> Result<(), Self> {
        let bytes = key.len().saturating_add(value.len());
        if bytes <= MAX_ROW_IMAGE_BYTES {
            return Ok(());
        }
        let shown = key.get(..KEY_SHOWN_BYTES).unwrap_or(key);
        Err(Self {
            collection: collection.to_owned(),
            key: String::from_utf8_lossy(shown).into_owned(),
            bytes,
        })
    }
}

/// A KV write refused before allocating a new hash table because the memory
/// governor denied the reservation (e.g. tenant or KV engine budget exceeded).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "KV memory budget exhausted for '{collection}' (database {database_id}, tenant {tenant_id}): \
     {detail}"
)]
pub struct KvMemoryQuotaExceeded {
    pub database_id: u64,
    pub tenant_id: u64,
    pub collection: String,
    pub detail: String,
}

/// A KV write the engine refuses whole, storing nothing.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum KvWriteRefusal {
    /// The write binds its row to `Surrogate::ZERO`.
    #[error(transparent)]
    Unbound(#[from] UnboundKvWrite),
    /// The row's key and value are over the row limit.
    #[error(transparent)]
    RowTooLarge(#[from] KvRowTooLarge),
    /// The table key already names another tenant's, database's, or collection's table.
    #[error(transparent)]
    IdentityConflict(#[from] super::engine::KvIdentityConflict),
    /// The memory governor denied the new table's pre-allocation reservation.
    #[error(transparent)]
    MemoryQuotaExceeded(#[from] KvMemoryQuotaExceeded),
}

impl KvWriteRefusal {
    /// The refusal of a write binding `surrogate` that stores `key` and
    /// `value` into `collection`, or `Ok` when the engine stores it. A
    /// multi-row write checks every row with this before it writes any.
    pub fn check(
        collection: &str,
        key: &[u8],
        value: &[u8],
        surrogate: Surrogate,
    ) -> Result<(), Self> {
        UnboundKvWrite::check(collection, surrogate)?;
        KvRowTooLarge::check(collection, key, value)?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "write_refusal_tests.rs"]
mod tests;
