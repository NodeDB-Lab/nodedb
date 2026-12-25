// SPDX-License-Identifier: BUSL-1.1

//! Whether a catalog row exists once this connection's uncommitted DDL is
//! counted.
//!
//! The in-memory registries and several catalog reads hold committed objects
//! only. An existence check that reads them alone refuses `DROP x; CREATE x`
//! inside a block, and accepts a second `CREATE x`.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::catalog_entry::incarnation::RowKey;
use crate::control::catalog_entry::incarnation::target::{RowChange, last_change};
use crate::control::server::shared::session::ddl_buffer;

/// `committed`, unless a buffered statement of this connection's open
/// transaction wrote or deleted `key`'s row.
pub fn exists_in_block(key: &RowKey<'_>, committed: bool) -> bool {
    ddl_buffer::with_buffered(|buffered| {
        last_change(buffered.iter().map(|item| &item.entry), key)
            .map(|change| matches!(change, RowChange::Written(_)))
    })
    .flatten()
    .unwrap_or(committed)
}

/// `committed`, as this connection's open transaction left it. `change` answers
/// `Some` for a buffered entry that wrote (`Some(record)`) or removed (`None`)
/// the record. The last such entry wins.
pub fn visible_in_block<T>(
    committed: Option<T>,
    change: impl Fn(&CatalogEntry) -> Option<Option<T>>,
) -> Option<T> {
    ddl_buffer::with_buffered(|buffered| {
        buffered
            .iter()
            .filter_map(|item| change(&item.entry))
            .last()
    })
    .flatten()
    .unwrap_or(committed)
}
