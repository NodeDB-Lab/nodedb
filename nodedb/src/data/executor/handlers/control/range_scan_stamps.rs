// SPDX-License-Identifier: BUSL-1.1

//! The stored valid interval of each row a stamped range scan returns.
//!
//! A sync snapshot reads its rows with a range scan. A row body holds no
//! valid interval, so the scan reads each row's current version stamps
//! from storage and names them beside the body.

use std::collections::HashMap;

use nodedb_types::StorageKey;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::response_codec::{StampedRow, encode_stamped_document_rows};

impl CoreLoop {
    /// The stored valid interval of the current version of each row in
    /// `keys`, keyed by the row's id text.
    ///
    /// A row with no live current version is an error: the scan returned it,
    /// so storage holds one, and a missing interval is never read as all
    /// time.
    pub(super) fn scanned_row_intervals<'k>(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        keys: impl Iterator<Item = &'k StorageKey>,
    ) -> crate::Result<HashMap<String, (i64, i64)>> {
        let mut intervals = HashMap::new();
        for key in keys {
            let interval = self
                .sparse
                .versioned_current_validity(database_id, tid, collection, key)?
                .ok_or_else(|| crate::Error::Internal {
                    detail: format!(
                        "range scan of '{collection}': row {key} has no current version to \
                         name its valid interval"
                    ),
                })?;
            intervals.insert(key.to_string(), interval);
        }
        Ok(intervals)
    }
}

/// Encode `rows` as stamped envelopes, each with its interval from
/// `intervals`.
pub(super) fn encode_stamped(
    collection: &str,
    rows: Vec<(String, Vec<u8>)>,
    intervals: &HashMap<String, (i64, i64)>,
) -> crate::Result<Vec<u8>> {
    let mut stamped = Vec::with_capacity(rows.len());
    for (id, data) in rows {
        let &(valid_from_ms, valid_until_ms) =
            intervals.get(&id).ok_or_else(|| crate::Error::Internal {
                detail: format!(
                    "range scan of '{collection}': row {id} has no read valid interval"
                ),
            })?;
        stamped.push(StampedRow {
            id,
            data,
            valid_from_ms,
            valid_until_ms,
        });
    }
    Ok(encode_stamped_document_rows(&stamped))
}
