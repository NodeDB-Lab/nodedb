// SPDX-License-Identifier: BUSL-1.1

//! What a columnar update decides before its first write: where each row is,
//! whether it moves to another primary key, the surrogate it is stored under,
//! and the stamp of a statement that moves bitemporal keys.
//!
//! The surrogate map binds a surrogate to one primary key. A moved row takes
//! the surrogate of its new key, which the Control Plane binds and the write
//! carries. The Data Plane allocates none, so a moved row with no carried
//! surrogate refuses the write.

use nodedb_columnar::pk_index::{RowLocation, encode_pk};
use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::{Surrogate, Value};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_mutation_apply::{ColumnarEngineKey, engine_missing};
use crate::data::executor::handlers::columnar_resolve::{
    UpdatePkCheckRow, check_update_post_image_pk_uniqueness,
};
use crate::data::executor::handlers::columnar_write::engine_location_surrogate;

/// The surrogate of each row an update moves to another primary key.
#[derive(Debug, Clone, Copy)]
pub(in crate::data::executor) enum MovedRowSurrogates<'a> {
    /// The surrogate bound to each row's new key, aligned with the rows.
    /// Empty when the write moves no row. A moved row with none is refused.
    Bound(&'a [Option<Surrogate>]),
    /// The replay of a log record that carries no surrogate for its moved
    /// rows. Each keeps the surrogate it had, so the committed write is not
    /// lost.
    KeepOld,
}

/// The `(old primary key, post-image)` rows of one columnar update.
#[derive(Debug, Clone, Copy)]
pub(in crate::data::executor) struct ColumnarUpdateRows<'a> {
    pub rows: &'a [(Value, Vec<Value>)],
    pub moved: MovedRowSurrogates<'a>,
}

/// One located row of an update.
pub(super) struct PreparedColumnarUpdate {
    pub(super) old_pk_bytes: Vec<u8>,
    pub(super) new_pk_bytes: Vec<u8>,
    pub(super) old_location: RowLocation,
    pub(super) old_surrogate: Option<Surrogate>,
    /// The surrogate the row is stored under after the update.
    pub(super) surrogate: Option<Surrogate>,
    pub(super) flushed_surrogate: Option<Surrogate>,
    pub(super) pk_changed: bool,
}

/// The refusal of a moved row whose write carries no surrogate for its new
/// key.
pub(in crate::data::executor) fn unbound_new_key(collection: &str) -> crate::Error {
    crate::Error::Internal {
        detail: format!(
            "UPDATE on columnar '{collection}' moves a row to another primary key, and the write \
             carries no surrogate for the new key; nothing is changed, run the UPDATE again as a \
             SQL statement"
        ),
    }
}

impl CoreLoop {
    /// Unify `_ts_system` across all rows in a PK-changing bitemporal batch so
    /// closing tombstones precede replacement versions at the same ordinal.
    pub(super) fn unify_bitemporal_pk_change_stamps(
        &self,
        key: &ColumnarEngineKey,
        schema: &ColumnarSchema,
        rows: &mut [(Value, Vec<Value>)],
    ) -> crate::Result<()> {
        let Some(ts_idx) = schema.ts_system_idx() else {
            return Ok(());
        };
        let Some(engine) = self.columnar_engines.get(key) else {
            return Ok(());
        };
        let mut any_pk_change = false;
        for (old_pk, new_row) in rows.iter() {
            if encode_pk(old_pk) != engine.encode_pk_from_row(new_row)? {
                any_pk_change = true;
                break;
            }
        }
        let Some(max_stamp) = any_pk_change
            .then(|| {
                rows.iter()
                    .filter_map(|(_, r)| r.get(ts_idx).and_then(Value::as_i64))
                    .max()
            })
            .flatten()
        else {
            return Ok(());
        };
        for (_, row) in rows.iter_mut() {
            if let Some(cell) = row.get_mut(ts_idx) {
                *cell = Value::Integer(max_stamp);
            }
        }
        Ok(())
    }

    /// Locate every row of an update, give each its surrogate, and refuse the
    /// statement on a duplicate primary key. Changes nothing.
    pub(super) fn prepare_columnar_updates(
        &self,
        key: &ColumnarEngineKey,
        schema: &ColumnarSchema,
        rows: &[(Value, Vec<Value>)],
        moved: MovedRowSurrogates<'_>,
    ) -> crate::Result<Vec<PreparedColumnarUpdate>> {
        let collection = key.2.as_str();
        let eng = self
            .columnar_engines
            .get(key)
            .ok_or_else(|| engine_missing(collection))?;
        let mut prepared = Vec::with_capacity(rows.len());
        for (old_pk, new_row) in rows {
            let old_pk_bytes = encode_pk(old_pk);
            let old_location = eng
                .pk_index()
                .get(&old_pk_bytes)
                .copied()
                .ok_or(nodedb_columnar::ColumnarError::PrimaryKeyNotFound)?;
            let new_pk_bytes = eng.encode_pk_from_row(new_row)?;
            let old_surrogate = engine_location_surrogate(
                eng,
                &self.columnar_flushed_surrogates,
                key,
                old_location,
            );
            let flushed_surrogate = (old_location.segment_id != eng.memtable_segment_id())
                .then_some(old_surrogate)
                .flatten();
            prepared.push(PreparedColumnarUpdate {
                pk_changed: new_pk_bytes != old_pk_bytes,
                old_pk_bytes,
                new_pk_bytes,
                old_location,
                old_surrogate,
                surrogate: old_surrogate,
                flushed_surrogate,
            });
        }
        if !prepared.is_empty() {
            let checks: Vec<_> = prepared
                .iter()
                .zip(rows)
                .map(|(p, (_, new_row))| UpdatePkCheckRow {
                    old_pk_bytes: &p.old_pk_bytes,
                    new_pk_bytes: &p.new_pk_bytes,
                    new_row,
                })
                .collect();
            check_update_post_image_pk_uniqueness(eng, schema, collection, &checks)?;
        }
        for (index, prep) in prepared.iter_mut().enumerate() {
            if prep.pk_changed
                && let MovedRowSurrogates::Bound(bound) = moved
            {
                let surrogate = bound.get(index).copied().flatten();
                prep.surrogate = Some(surrogate.ok_or_else(|| unbound_new_key(collection))?);
            }
        }
        Ok(prepared)
    }
}
