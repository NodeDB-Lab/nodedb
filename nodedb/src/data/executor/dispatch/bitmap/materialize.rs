// SPDX-License-Identifier: BUSL-1.1

//! Sub-plan execution → `SurrogateBitmap` materialization.
//!
//! The executor calls `collect_surrogates` on the rows of a document or array
//! sub-plan. Their `doc_id` strings are 8-char lowercase-hex-encoded surrogate
//! u32 values (the canonical storage-key encoding). This function parses those
//! ids into `Surrogate` values and accumulates them into a `SurrogateBitmap`.
//!
//! A KV key or columnar `id` can read as such a string, so the rows of those
//! engines never come here. A doc_id that is no hex surrogate yields no
//! bitmap: a partial one drops rows.

use nodedb_types::{StorageKey, SurrogateBitmap};

/// Parse a sequence of `(doc_id, _bytes)` pairs into a `SurrogateBitmap`.
///
/// Accepts 8-char lowercase-hex doc_ids produced by `StorageKey`'s `Display`
/// impl. `None` when any id does not conform.
pub(crate) fn collect_surrogates(docs: &[(String, Vec<u8>)]) -> Option<SurrogateBitmap> {
    let mut bm = SurrogateBitmap::new();
    for (doc_id, _) in docs {
        bm.insert(StorageKey::parse(doc_id)?.surrogate());
    }
    Some(bm)
}

#[cfg(test)]
#[path = "materialize_tests.rs"]
mod tests;
