// SPDX-License-Identifier: BUSL-1.1

//! The stored row a catalog entry names, and the incarnation of that row.

mod fence_target;
mod row_key;
#[cfg(test)]
pub(crate) mod test_rows;
mod touched;

pub use fence_target::{carried_target, with_target};
pub use row_key::{Incarnation, RowKey};
pub use touched::{RowChange, delete_key, last_change, written_row};
