// SPDX-License-Identifier: BUSL-1.1

//! The stored rules that name a column, and the guard that keeps `DROP COLUMN`
//! and `RENAME COLUMN` from detaching one.

mod access_rules;
mod collection_rules;
mod guard;
mod names;
mod owned_sequences;
mod related_objects;

pub(super) use guard::{ColumnChange, ColumnOperation, refuse_if_column_has_dependents};
pub(super) use owned_sequences::owned_sequence_drop_entries;
