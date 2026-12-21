// SPDX-License-Identifier: BUSL-1.1

//! The `_ts_system` ordinal each row of a bitemporal columnar write stamps,
//! by the rule every bitemporal write stamps by (`KeyStamps`).
//!
//! An insert row starts from one ordinal of the insert's run: the Calvin
//! transaction's ordinal, else `system_from + row`, else a fresh ordinal.
//! An UPDATE's new versions and a DELETE's tombstones start from one ordinal
//! for the statement. Each row then rises above its keys' newest versions.
//! For an UPDATE those keys are the key it supersedes and, for a
//! key-changing update, the new key. A `_ts_system` the client sends or the
//! SET list assigns never decides the stamp.
//!
//! A RESTORE re-issue (`ColumnarInsertIntent::Restore`) stamps no row here:
//! it installs each row at the stamps its `restored_versions` entry carries
//! (`restore_ingest.rs`).
//!
//! A key's newest stored version is its bound row or, for a key a delete
//! closed, the tombstone, whichever is newer.

use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::value::Value;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::bitemporal_time::KeyStamps;

/// What one row's stamp is decided from.
pub(super) struct RowStampInput<'a> {
    pub engine_key: &'a (nodedb_types::DatabaseId, crate::types::TenantId, String),
    pub schema: &'a ColumnarSchema,
    /// The first ordinal of the insert's carried run.
    pub system_from: Option<i64>,
    pub row_idx: usize,
    /// The row in schema order, its `_ts_system` cell not yet final.
    pub values: &'a [Value],
}

impl CoreLoop {
    /// The `_ts_system` ordinal row `input.row_idx` of a bitemporal columnar
    /// insert stamps. The stamp folds into the shared clock.
    ///
    /// `Err` when the collection has no engine, or when the key's stored
    /// rows do not read.
    pub(super) fn columnar_row_stamp(
        &self,
        input: RowStampInput<'_>,
        batch: &mut KeyStamps,
    ) -> crate::Result<i64> {
        let RowStampInput {
            engine_key,
            schema,
            system_from,
            row_idx,
            values,
        } = input;
        let engine = self
            .columnar_engines
            .get(engine_key)
            .ok_or_else(|| missing_engine(engine_key))?;
        let pk_bytes = engine.encode_pk_from_row(values)?;
        let base = self.columnar_system_ordinal(system_from, row_idx);
        let stamp = batch.stamp_row(base, vec![pk_bytes], |pk| {
            self.newest_stored_stamp(engine_key, schema, pk)
        })?;
        self.observe_bitemporal_ordinal(stamp);
        Ok(stamp)
    }
}

impl CoreLoop {
    /// Stamp the new version of every row a bitemporal columnar UPDATE
    /// writes: `(old primary key, post-image)` pairs in apply order. A
    /// collection that is not bitemporal stamps nothing.
    ///
    /// The statement's base is the Calvin transaction's ordinal, else the
    /// carried `system_from` (folded into the shared clock), else a fresh
    /// ordinal. Each row rises above its old and new keys' newest versions
    /// ([`KeyStamps`]). Every stamp folds.
    ///
    /// `Err` when the collection has no engine, a stored row does not read,
    /// or a post-image has no key.
    pub(in crate::data::executor) fn stamp_columnar_update_rows(
        &self,
        engine_key: &(nodedb_types::DatabaseId, crate::types::TenantId, String),
        schema: &ColumnarSchema,
        rows: &mut [(Value, Vec<Value>)],
        system_from: Option<i64>,
    ) -> crate::Result<()> {
        let Some(ts_idx) = schema.ts_system_idx() else {
            return Ok(());
        };
        let engine = self
            .columnar_engines
            .get(engine_key)
            .ok_or_else(|| missing_engine(engine_key))?;
        let base = self.columnar_system_ordinal(system_from, 0);
        let mut batch = KeyStamps::default();
        for (old_pk, new_row) in rows.iter_mut() {
            let old_bytes = nodedb_columnar::pk_index::encode_pk(old_pk);
            let new_bytes = engine.encode_pk_from_row(new_row)?;
            let stamp = batch.stamp_row(base, vec![old_bytes, new_bytes], |pk| {
                self.newest_stored_stamp(engine_key, schema, pk)
            })?;
            self.observe_bitemporal_ordinal(stamp);
            if let Some(cell) = new_row.get_mut(ts_idx) {
                *cell = Value::Integer(stamp);
            }
        }
        Ok(())
    }
}

/// The error of a bitemporal columnar write whose collection has no engine
/// on this core.
fn missing_engine(
    engine_key: &(nodedb_types::DatabaseId, crate::types::TenantId, String),
) -> crate::Error {
    crate::Error::Internal {
        detail: format!(
            "bitemporal columnar '{}': no engine on this core to stamp _ts_system against",
            engine_key.2
        ),
    }
}

impl CoreLoop {
    /// The stamp of the newest stored version of `pk_bytes`: its bound row,
    /// or the tombstone that closed it, whichever is newer. `None` for a key
    /// with neither.
    ///
    /// `Err` when either row does not read.
    pub(in crate::data::executor) fn newest_stored_stamp(
        &self,
        engine_key: &(nodedb_types::DatabaseId, crate::types::TenantId, String),
        schema: &ColumnarSchema,
        pk_bytes: &[u8],
    ) -> crate::Result<Option<i64>> {
        let bound = self
            .read_columnar_row_by_pk(engine_key, pk_bytes)?
            .and_then(|row| stored_stamp(schema, &row));
        let closed = self
            .read_columnar_closed_row(engine_key, pk_bytes)?
            .and_then(|row| stored_stamp(schema, &row));
        Ok(bound.max(closed))
    }
}

/// The `_ts_system` stamp a stored row carries.
pub(in crate::data::executor) fn stored_stamp(
    schema: &ColumnarSchema,
    row: &[Value],
) -> Option<i64> {
    match row.get(schema.ts_system_idx()?) {
        Some(Value::Integer(stamp)) => Some(*stamp),
        _ => None,
    }
}

#[cfg(test)]
#[path = "system_stamp_tests.rs"]
mod tests;
