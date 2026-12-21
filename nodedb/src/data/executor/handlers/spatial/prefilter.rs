// SPDX-License-Identifier: BUSL-1.1

use nodedb_types::SurrogateBitmap;

/// Whether `doc_id`'s surrogate is a member of `prefilter`.
///
/// `doc_id` is the hex-encoded surrogate for a document-collection row, or
/// a columnar-family user `id` that never parses as a storage key — the
/// latter is never admitted, matching a sparse miss on a parsed key.
pub(super) fn prefilter_admits(prefilter: &SurrogateBitmap, doc_id: &str) -> bool {
    match nodedb_types::StorageKey::parse(doc_id) {
        Some(key) => prefilter.contains(key.surrogate()),
        None => false,
    }
}

#[cfg(test)]
#[path = "prefilter_tests.rs"]
mod tests;
