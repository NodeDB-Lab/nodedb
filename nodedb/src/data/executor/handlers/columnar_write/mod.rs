// SPDX-License-Identifier: BUSL-1.1

//! Columnar base insert handler.
//!
//! Writes rows to `nodedb-columnar`'s `MutationEngine`. Accepts msgpack payload
//! (array of objects). Creates the engine on first insert with the catalog
//! schema the plan carries. Only a plan with no schema infers one from the
//! first row.

pub mod flush;
pub mod geometry_index;
mod geometry_prepare;
#[cfg(test)]
mod geometry_prepare_tests;
pub mod geometry_remove;
pub mod insert;
pub mod read_prior;
pub mod restore_ingest;
pub mod row_ingest;
pub mod schema;
pub mod schema_adopt;
pub mod search_index;
pub mod search_remove;
pub mod system_stamp;

pub(in crate::data::executor) use geometry_index::GeometryIndexDelta;
pub(in crate::data::executor) use geometry_remove::{
    RemovedColumnarRow, RemovedSpatialEntry, schema_has_geometry,
};
pub(in crate::data::executor) use insert::ColumnarInsertParams;

/// Copy the incoming row's `_ts_system` stamp onto `merged`, the row an
/// `ON CONFLICT DO UPDATE` merge built from the prior row. A schema with no
/// `_ts_system` column is left as it is.
pub(in crate::data::executor) fn keep_fresh_system_stamp(
    schema: &nodedb_types::columnar::ColumnarSchema,
    incoming: &[nodedb_types::Value],
    merged: &mut [nodedb_types::Value],
) {
    if let Some(idx) = schema.ts_system_idx()
        && let (Some(stamp), Some(slot)) = (incoming.get(idx), merged.get_mut(idx))
    {
        *slot = stamp.clone();
    }
}
pub(in crate::data::executor) use schema::{
    coerce_columnar_row, ndb_field_to_value, render_system_ms, row_values_to_object,
    row_values_to_user_object,
};
pub(in crate::data::executor) use search_index::{ColumnarSearchRow, ColumnarSearchTarget};
pub(in crate::data::executor) use search_remove::{
    ColumnarSearchRemove, engine_location_surrogate, wal_insert_sys_from,
};
// `ensure_columnar_engine_schema` is an inherent `CoreLoop` method (defined
// in `schema.rs`), called via `self.` — no re-export needed.
// `flush_columnar_memtable_if_needed`, `index_columnar_geometry_columns`, and
// `insert_columnar_rows` are inherent `CoreLoop` methods (defined in
// `flush.rs`, `geometry_index.rs`, `row_ingest.rs`), called via `self.` — no
// re-export needed.
