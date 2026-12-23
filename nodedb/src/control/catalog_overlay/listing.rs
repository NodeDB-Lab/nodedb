// SPDX-License-Identifier: BUSL-1.1

//! Uncommitted-DDL overlay for a catalog listing.
//!
//! See [`super::collection`] for the mechanism this mirrors. The caller names
//! the row identity and the entries that change the listing.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::server::shared::session::ddl_buffer;

/// What one buffered entry does to a listing.
pub enum RowChange<T, K> {
    /// The entry writes this row.
    Put(T),
    /// The entry removes the row with this identity.
    Delete(K),
}

/// Replay this connection's uncommitted DDL over a committed listing, in
/// statement order. `key` is the row identity. `change` answers `None` for an
/// entry that leaves the listing as it is.
pub fn resolve_rows<T: Clone, K: PartialEq>(
    committed: Vec<T>,
    key: impl Fn(&T) -> K,
    change: impl Fn(&CatalogEntry) -> Option<RowChange<T, K>>,
) -> Vec<T> {
    let replayed = ddl_buffer::with_buffered(|buffered| {
        let mut rows = committed.clone();
        for item in buffered {
            match change(&item.entry) {
                Some(RowChange::Put(row)) => {
                    let identity = key(&row);
                    rows.retain(|existing| key(existing) != identity);
                    rows.push(row);
                }
                Some(RowChange::Delete(identity)) => {
                    rows.retain(|existing| key(existing) != identity);
                }
                None => {}
            }
        }
        rows
    });
    replayed.unwrap_or(committed)
}
