// SPDX-License-Identifier: BUSL-1.1

//! The columns `ALTER ... ADD COLUMN` added to a timeseries collection, as
//! its memtable and its partition reads take them.
//!
//! An added column takes the type its declaration names, never a type
//! inferred from a later write's value. A row stored before the column
//! existed holds the column's backfill.
//!
//! A column an open transaction added is pending. No live memtable takes
//! it. A read by that transaction widens a copy of the memtable and each
//! partition with it, so a committed row reads its backfill.

use nodedb_physical::physical_plan::TimeseriesSchema;
use nodedb_types::columnar::ColumnDef;

use crate::data::executor::core_loop::CoreLoop;
use crate::engine::timeseries::columnar_memtable::ColumnarMemtable;
use crate::engine::timeseries::schema_evolution::{AddedTsColumn, added_ts_column};
use crate::types::{DatabaseId, TenantId, TxnId};

impl CoreLoop {
    /// The added columns of timeseries collection `key`, typed as its
    /// memtable stores them. Empty when the collection added none.
    pub(in crate::data::executor) fn ts_added_columns(
        &self,
        key: &(DatabaseId, TenantId, String),
    ) -> crate::Result<Vec<AddedTsColumn>> {
        let Some(config) = self.doc_configs.get(key) else {
            return Ok(Vec::new());
        };
        match config.timeseries.as_deref() {
            Some(declared) if !config.added_columns.is_empty() => {
                typed_added_columns(declared, &config.added_columns)
            }
            _ => Ok(Vec::new()),
        }
    }

    /// The columns transaction `txn` added to timeseries collection `key`
    /// and has not committed, typed as a memtable stores them. No live
    /// memtable holds one. Empty for every other transaction, and outside
    /// one.
    pub(in crate::data::executor) fn ts_pending_columns(
        &self,
        key: &(DatabaseId, TenantId, String),
        txn: Option<TxnId>,
    ) -> crate::Result<Vec<AddedTsColumn>> {
        let pending = self.pending_columns_of(key, txn);
        if pending.is_empty() {
            return Ok(Vec::new());
        }
        match self
            .doc_configs
            .get(key)
            .and_then(|c| c.timeseries.as_deref())
        {
            Some(declared) => typed_added_columns(declared, pending),
            None => Ok(Vec::new()),
        }
    }

    /// The added columns a read of `key` by transaction `txn` widens a
    /// partition with: every committed added column, then each column `txn`
    /// added and has not committed.
    pub(in crate::data::executor) fn ts_read_columns(
        &self,
        key: &(DatabaseId, TenantId, String),
        txn: Option<TxnId>,
    ) -> crate::Result<Vec<AddedTsColumn>> {
        let mut columns = self.ts_added_columns(key)?;
        columns.extend(self.ts_pending_columns(key, txn)?);
        Ok(columns)
    }

    /// A copy of the live memtable of `key`, widened with each column `txn`
    /// added and has not committed. Every buffered row holds the column's
    /// backfill. `None` when `txn` has no pending column or the core holds
    /// no memtable: the read then uses the live memtable.
    pub(in crate::data::executor) fn ts_txn_memtable(
        &self,
        key: &(DatabaseId, TenantId, String),
        txn: Option<TxnId>,
    ) -> crate::Result<Option<ColumnarMemtable>> {
        let pending = self.ts_pending_columns(key, txn)?;
        if pending.is_empty() {
            return Ok(None);
        }
        let Some(live) = self.columnar_memtables.get(key) else {
            return Ok(None);
        };
        let mut copy = ColumnarMemtable::from_snapshot(live.export_snapshot(), live.config())?;
        for column in &pending {
            copy.add_filled_column(column)?;
        }
        Ok(Some(copy))
    }

    /// Widen the live memtable of timeseries collection `key` with every
    /// added column it lacks, as the register after an ALTER carries them.
    ///
    /// A memtable that holds rows flushes first. Its rows land in a partition
    /// that predates the column, and the partition read fills the column's
    /// backfill. The partition's replay stamp names every record those rows
    /// came from, so a restart never replays one of them into a memtable
    /// that holds the column. The empty memtable then takes the column.
    pub(in crate::data::executor) fn adopt_ts_added_columns(
        &mut self,
        key: &(DatabaseId, TenantId, String),
        declared: &TimeseriesSchema,
        added: &[ColumnDef],
    ) -> crate::Result<()> {
        let columns = typed_added_columns(declared, added)?;
        let Some(memtable) = self.columnar_memtables.get(key) else {
            return Ok(());
        };
        let lacks_one = columns.iter().any(|column| {
            !memtable
                .schema()
                .columns
                .iter()
                .any(|(name, _)| *name == column.name)
        });
        if !lacks_one {
            return Ok(());
        }
        if !memtable.is_empty() {
            let now_ms = self.ingest_now_ms();
            self.flush_ts_collection(key.1, key.0, &key.2, now_ms)?;
        }
        self.widen_ts_memtable(key, &columns)
    }

    /// Widen the live memtable of collection `key` with every added column
    /// it lacks, before an ingest evolves the memtable from its rows.
    ///
    /// A restart replays a record above the last flush into the memtable a
    /// checkpoint restored, which can predate an ALTER. The added column
    /// joins with its declared type before the record's rows land, so no
    /// value types it. A buffered row takes the column's backfill. An ingest
    /// never flushes here: a flush between records belongs to the admission
    /// gate.
    pub(in crate::data::executor) fn adopt_ts_added_columns_for_ingest(
        &mut self,
        key: &(DatabaseId, TenantId, String),
    ) -> crate::Result<()> {
        let (Some(memtable), Some(config)) =
            (self.columnar_memtables.get(key), self.doc_configs.get(key))
        else {
            return Ok(());
        };
        if config.timeseries.is_none() || config.added_columns.is_empty() {
            return Ok(());
        }
        let schema_cols = &memtable.schema().columns;
        let all_present = config
            .added_columns
            .iter()
            .all(|def| schema_cols.iter().any(|(name, _)| *name == def.name));
        if all_present {
            return Ok(());
        }
        let columns = self.ts_added_columns(key)?;
        self.widen_ts_memtable(key, &columns)
    }

    fn widen_ts_memtable(
        &mut self,
        key: &(DatabaseId, TenantId, String),
        columns: &[AddedTsColumn],
    ) -> crate::Result<()> {
        let Some(memtable) = self.columnar_memtables.get_mut(key) else {
            return Ok(());
        };
        for column in columns {
            memtable.add_filled_column(column)?;
        }
        Ok(())
    }
}

/// Each of `added` typed by its declaration in `declared`, with the cell a
/// row stored before it holds.
///
/// `Internal` when an added column has no declaration: the catalog lists the
/// column without its declared type.
fn typed_added_columns(
    declared: &TimeseriesSchema,
    added: &[ColumnDef],
) -> crate::Result<Vec<AddedTsColumn>> {
    added
        .iter()
        .map(|def| {
            let declared_type = declared
                .columns
                .iter()
                .find(|(name, _)| *name == def.name)
                .map(|(_, type_str)| type_str.as_str())
                .ok_or_else(|| crate::Error::Internal {
                    detail: format!(
                        "timeseries column '{}' was added with no declared type",
                        def.name
                    ),
                })?;
            let backfill = def
                .backfill_value()
                .map_err(|e| crate::Error::Serialization {
                    format: "msgpack".to_string(),
                    detail: format!("backfill of column '{}' does not decode: {e}", def.name),
                })?;
            added_ts_column(&def.name, declared_type, &backfill)
        })
        .collect()
}
