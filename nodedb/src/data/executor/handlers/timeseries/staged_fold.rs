// SPDX-License-Identifier: BUSL-1.1

//! Fold a transaction's staged timeseries rows into a grouped aggregate, so
//! an in-transaction aggregate reads its own writes.
//!
//! The staged rows are ingested into a scratch memtable under the
//! collection's live schema and aggregated by the same grouped scan the
//! committed rows go through. Group keys therefore encode identically and
//! the two results merge group by group.

use nodedb_types::Value;

use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::engine::timeseries::columnar_memtable::{
    ColumnValue, ColumnarMemtable, ColumnarMemtableConfig, ColumnarSchema,
};
use crate::engine::timeseries::grouped_scan::{GroupedAggResult, aggregate_memtable};
use crate::engine::timeseries::resolved_ingest::empty_value;
use crate::engine::timeseries::value_cell::value_cell;
use crate::types::{DatabaseId, TenantId, TxnId};

/// Inputs to [`CoreLoop::fold_staged_ts_rows`].
pub(super) struct StagedFold<'a> {
    pub database_id: DatabaseId,
    pub tid: TenantId,
    /// The transaction whose staged rows these are. They carry each column
    /// it added and has not committed.
    pub txn_id: Option<TxnId>,
    pub collection: &'a str,
    /// The staged rows, already admitted by the time range, WHERE
    /// predicate and read policy.
    pub rows: &'a [Value],
    pub group_by: &'a [String],
    pub aggregates: &'a [(String, String)],
    pub rls_predicates: &'a [ScanFilter],
    pub filter_predicates: &'a [ScanFilter],
    pub time_range: (i64, i64),
    pub bucket_interval_ms: i64,
}

impl CoreLoop {
    /// Aggregate the staged rows into `merged`.
    pub(super) fn fold_staged_ts_rows(
        &self,
        merged: &mut GroupedAggResult,
        p: StagedFold<'_>,
    ) -> crate::Result<()> {
        if p.rows.is_empty() {
            return Ok(());
        }
        let key = (p.database_id, p.tid, p.collection.to_string());
        let mut schema = match self.columnar_memtables.get(&key) {
            Some(mt) => mt.schema().clone(),
            None => self
                .declared_ts_memtable_schema(p.database_id, p.tid, p.collection)
                .ok_or_else(|| crate::Error::Internal {
                    detail: format!(
                        "timeseries collection '{}' has staged rows but no schema to fold them \
                         under",
                        p.collection
                    ),
                })?,
        };
        // A staged row also carries each column the transaction added. No
        // live memtable holds one, so the scratch memtable takes it here.
        for column in self.ts_pending_columns(&key, p.txn_id)? {
            if !schema.columns.iter().any(|(name, _)| *name == column.name) {
                schema.columns.push((column.name, column.col_type));
                schema.codecs.push(nodedb_codec::ColumnCodec::Auto);
            }
        }
        let mut scratch = ColumnarMemtable::new(
            schema.clone(),
            ColumnarMemtableConfig::from_tuning(&self.ts_tuning),
        );
        for row in p.rows {
            scratch.ingest_row(0, &row_values(&schema, row)?)?;
        }
        if let Some(result) = aggregate_memtable(
            &scratch,
            p.group_by,
            p.aggregates,
            p.rls_predicates,
            p.filter_predicates,
            p.time_range,
            p.bucket_interval_ms,
        )
        .map_err(crate::Error::from)?
        {
            merged.merge(&result);
        }
        Ok(())
    }
}

/// A staged row's values in `schema`'s column order. A column the row does
/// not carry, or carries as NULL, takes the column's empty value, as a
/// committed ingest stores it.
fn row_values(schema: &ColumnarSchema, row: &Value) -> crate::Result<Vec<ColumnValue>> {
    let Value::Object(map) = row else {
        return Err(crate::Error::Internal {
            detail: "staged timeseries row is not an object".into(),
        });
    };
    schema
        .columns
        .iter()
        .map(|(name, column_type)| {
            let value = map
                .iter()
                .find(|(column, _)| column.eq_ignore_ascii_case(name))
                .map(|(_, value)| value);
            match value {
                None | Some(Value::Null) => Ok(empty_value(*column_type)),
                Some(value) => value_cell(name, *column_type, value),
            }
        })
        .collect()
}
