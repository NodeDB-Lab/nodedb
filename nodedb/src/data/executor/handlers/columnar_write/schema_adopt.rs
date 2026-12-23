// SPDX-License-Identifier: BUSL-1.1

//! A registered collection's added columns join its live engine.
//!
//! `ALTER ... ADD COLUMN` re-registers the collection on every core with the
//! columns it added. The live `MutationEngine` of a columnar or spatial
//! collection, and the live memtable of a timeseries collection, take each
//! column they lack. A buffered row takes the column's backfill. A flushed
//! segment or partition keeps its columns, and a read fills the added ones.
//!
//! A column an open transaction added is pending: no live engine takes it.
//! Only that transaction sees it. Its staged rows are laid out in the
//! engine's schema plus the pending columns ([`CoreLoop::columnar_txn_schema`]).

use nodedb_physical::physical_plan::{PendingColumns, TimeseriesSchema};
use nodedb_types::columnar::{ColumnDef, ColumnarSchema};
use nodedb_types::value::Value;

use crate::data::executor::core_loop::CoreLoop;
use crate::types::{DatabaseId, TenantId, TxnId};

impl CoreLoop {
    /// Widen the live engine of collection `key` with `added`.
    ///
    /// `timeseries` is the registered timeseries declaration, `Some` for a
    /// timeseries collection only. A collection with no live engine on this
    /// core takes the columns when its engine is created.
    pub(in crate::data::executor) fn adopt_added_columns(
        &mut self,
        key: &(DatabaseId, TenantId, String),
        timeseries: Option<&TimeseriesSchema>,
        added: &[ColumnDef],
    ) -> crate::Result<()> {
        if let Some(declared) = timeseries {
            return self.adopt_ts_added_columns(key, declared, added);
        }
        let Some(engine) = self.columnar_engines.get_mut(key) else {
            return Ok(());
        };
        let target = widened_schema(engine.schema(), added, &key.2)?;
        engine.adopt_schema(&target).map_err(crate::Error::from)
    }
}

impl CoreLoop {
    /// The columns of `key` that transaction `txn` added and has not
    /// committed. Empty for every other transaction, and outside one.
    pub(in crate::data::executor) fn pending_columns_of(
        &self,
        key: &(DatabaseId, TenantId, String),
        txn: Option<TxnId>,
    ) -> &[ColumnDef] {
        let pending = self.doc_configs.get(key).and_then(|c| c.pending.as_ref());
        PendingColumns::visible_to(pending, txn)
    }

    /// The schema transaction `txn`'s staged columnar rows of `key` are laid
    /// out in: the live engine's schema, then every column `txn` added and
    /// has not committed. `None` when the core holds no engine.
    ///
    /// A staged row stores a pending column's value in the transaction's
    /// overlay, never in the engine. After the COMMIT's register the engine
    /// holds the column in the same position, so the layout reads the same.
    pub(in crate::data::executor) fn columnar_txn_schema(
        &self,
        key: &(DatabaseId, TenantId, String),
        txn: Option<TxnId>,
    ) -> crate::Result<Option<ColumnarSchema>> {
        let Some(engine) = self.columnar_engines.get(key) else {
            return Ok(None);
        };
        let pending = self.pending_columns_of(key, txn);
        if pending.is_empty() {
            return Ok(Some(engine.schema().clone()));
        }
        widened_schema(engine.schema(), pending, &key.2).map(Some)
    }

    /// The layout a read inside transaction `txn` sees when `txn` added
    /// columns to `key`: the widened schema, and the cell each pending column
    /// reads on a stored row. `None` when `txn` has no pending column or the
    /// core holds no engine.
    pub(in crate::data::executor) fn columnar_pending_layout(
        &self,
        key: &(DatabaseId, TenantId, String),
        txn: Option<TxnId>,
    ) -> crate::Result<Option<(ColumnarSchema, Vec<Value>)>> {
        let pending = self.pending_columns_of(key, txn);
        if pending.is_empty() {
            return Ok(None);
        }
        let Some(engine) = self.columnar_engines.get(key) else {
            return Ok(None);
        };
        let schema = widened_schema(engine.schema(), pending, &key.2)?;
        let cells = pending
            .iter()
            .map(|def| {
                def.backfill_value().map_err(|e| crate::Error::Internal {
                    detail: format!(
                        "columnar collection '{}': the backfill of pending column '{}' does \
                         not decode: {e}",
                        key.2, def.name
                    ),
                })
            })
            .collect::<crate::Result<Vec<_>>>()?;
        Ok(Some((schema, cells)))
    }

    /// Resolve the schema for `key` during `ResolveTxnPart` of `txn_id`,
    /// falling back to `txn_created_columnar_engines` or `schema_bytes` when
    /// `UnregisterCollection` cleared `self.columnar_engines` before `COMMIT`
    /// resolved the transaction's staged rows.
    pub(in crate::data::executor) fn columnar_resolve_schema(
        &self,
        key: &(DatabaseId, TenantId, String),
        txn_id: TxnId,
        schema_bytes: &[u8],
    ) -> crate::Result<Option<ColumnarSchema>> {
        if let Some(schema) = self.columnar_txn_schema(key, Some(txn_id))? {
            return Ok(Some(schema));
        }
        let pending = self.pending_columns_of(key, Some(txn_id));
        if let Some(created) = self
            .txn_created_columnar_engines
            .get(&txn_id)
            .and_then(|m| m.get(key))
        {
            if pending.is_empty() {
                return Ok(Some(created.clone()));
            }
            return widened_schema(created, pending, &key.2).map(Some);
        }
        if !schema_bytes.is_empty() {
            let mut schema: ColumnarSchema =
                zerompk::from_msgpack(schema_bytes).map_err(|e| crate::Error::Internal {
                    detail: format!(
                        "columnar resolve: failed to decode schema_bytes for '{}': {e}",
                        key.2
                    ),
                })?;
            if let Some(config) = self.doc_configs.get(key) {
                schema
                    .columns
                    .retain(|c| !config.pending.as_ref().is_some_and(|p| p.holds(&c.name)));
                if !config.added_columns.is_empty() {
                    schema = widened_schema(&schema, &config.added_columns, &key.2)?;
                }
            }
            if self.is_bitemporal(key.0.as_u64(), key.1.as_u64(), &key.2) {
                schema = super::schema::prepend_bitemporal_columns(schema);
            }
            if pending.is_empty() {
                return Ok(Some(schema));
            }
            return widened_schema(&schema, pending, &key.2).map(Some);
        }
        Ok(None)
    }
}

/// `schema` with every column of `added`, as [`ColumnarSchema::with_added_columns`]
/// widens it. A column of the same name and another type is an internal
/// error naming `collection`: the engine and the catalog disagree.
pub(in crate::data::executor) fn widened_schema(
    schema: &ColumnarSchema,
    added: &[ColumnDef],
    collection: &str,
) -> crate::Result<ColumnarSchema> {
    schema
        .with_added_columns(added)
        .map_err(|e| crate::Error::Internal {
            detail: format!(
                "columnar collection '{collection}': the registered added columns do not fit \
                 the live schema: {e}"
            ),
        })
}
