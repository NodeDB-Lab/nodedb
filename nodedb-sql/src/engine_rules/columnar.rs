// SPDX-License-Identifier: Apache-2.0

//! Engine rules for plain columnar collections.

use crate::engine_rules::*;
use crate::error::{Result, SqlError};
use crate::types::*;

pub struct ColumnarRules;

impl EngineRules for ColumnarRules {
    fn plan_insert(&self, p: InsertParams) -> Result<Vec<SqlPlan>> {
        Ok(vec![SqlPlan::Insert(InsertPlan {
            returning: None,
            collection: p.collection,
            engine: EngineType::Columnar,
            route: WriteRoute::ColumnarFamily,
            rows: p.rows,
            valid_time: p.valid_time,
            volatile_defaults: p.volatile_defaults,
            if_absent: p.if_absent,
            column_schema: p.column_schema,
            primary_key: p.primary_key,
        })])
    }

    /// `UPSERT` / `INSERT ... ON CONFLICT (pk) DO UPDATE` on columnar.
    /// Duplicate PK tombstones the prior row via the segment's delete
    /// bitmap; the new row (or its merged form, when `on_conflict_updates`
    /// is non-empty) is appended. Sort-key semantics are unchanged.
    fn plan_insert_select(&self, p: InsertSelectParams) -> Result<Vec<SqlPlan>> {
        Err(SqlError::Unsupported {
            detail: format!(
                "INSERT ... SELECT into columnar collection '{}' is not supported; \
                 the target must be a document collection",
                p.collection
            ),
        })
    }

    fn plan_upsert(&self, p: UpsertParams) -> Result<Vec<SqlPlan>> {
        Ok(vec![SqlPlan::Upsert(UpsertPlan {
            returning: None,
            collection: p.collection,
            engine: EngineType::Columnar,
            route: WriteRoute::ColumnarFamily,
            rows: p.rows,
            valid_time: p.valid_time,
            volatile_defaults: p.volatile_defaults,
            on_conflict_updates: p.on_conflict_updates,
            on_conflict_valid_time: p.on_conflict_valid_time,
            column_schema: p.column_schema,
            primary_key: p.primary_key,
        })])
    }

    fn plan_scan(&self, p: ScanParams) -> Result<SqlPlan> {
        p.temporal.require_bitemporal(&p.collection, p.bitemporal)?;
        Ok(SqlPlan::Scan {
            collection: p.collection,
            alias: p.alias,
            engine: EngineType::Columnar,
            filters: p.filters,
            projection: p.projection,
            sort_keys: p.sort_keys,
            limit: p.limit,
            offset: p.offset,
            distinct: p.distinct,
            window_functions: p.window_functions,
            temporal: p.temporal,
        })
    }

    fn plan_point_get(&self, p: PointGetParams) -> Result<SqlPlan> {
        Ok(SqlPlan::PointGet {
            collection: p.collection,
            alias: p.alias,
            engine: EngineType::Columnar,
            key_column: p.key_column,
            key_value: p.key_value,
            projection: p.projection,
        })
    }

    fn plan_update(&self, p: UpdateParams) -> Result<Vec<SqlPlan>> {
        Ok(vec![SqlPlan::Update {
            collection: p.collection,
            engine: EngineType::Columnar,
            assignments: p.assignments,
            valid_time: p.valid_time,
            filters: p.filters,
            target_keys: p.target_keys,
            returning: p.returning,
            volatile_defaults: p.volatile_defaults,
            selection_query: p.selection_query,
        }])
    }

    /// `UPDATE ... FROM` writes through the document join-update, which
    /// columnar storage does not take.
    fn plan_update_from(&self, p: UpdateFromParams) -> Result<Vec<SqlPlan>> {
        Err(SqlError::Unsupported {
            detail: format!(
                "UPDATE ... FROM is not supported on columnar collection '{}'; \
                 the target must be a document collection",
                p.collection
            ),
        })
    }

    fn plan_delete(&self, p: DeleteParams) -> Result<Vec<SqlPlan>> {
        Ok(vec![SqlPlan::Delete {
            returning: None,
            collection: p.collection,
            engine: EngineType::Columnar,
            filters: p.filters,
            target_keys: p.target_keys,
            selection_query: p.selection_query,
            limit: p.limit,
        }])
    }

    fn plan_truncate(&self, p: TruncateParams) -> Result<Vec<SqlPlan>> {
        Ok(vec![SqlPlan::Truncate {
            collection: p.collection,
            engine: EngineType::Columnar,
            restart_identity: p.restart_identity,
        }])
    }

    /// Each row loads as one INSERT.
    fn plan_bulk_load(&self, _p: BulkLoadParams) -> Result<BulkLoadPlan> {
        Ok(BulkLoadPlan::RowInserts)
    }

    fn plan_aggregate(&self, p: AggregateParams) -> Result<SqlPlan> {
        p.temporal.require_bitemporal(&p.collection, p.bitemporal)?;
        let base_scan = SqlPlan::Scan {
            collection: p.collection,
            alias: p.alias,
            engine: EngineType::Columnar,
            filters: p.filters,
            projection: Vec::new(),
            sort_keys: Vec::new(),
            limit: None,
            offset: 0,
            distinct: false,
            window_functions: Vec::new(),
            temporal: p.temporal,
        };
        Ok(SqlPlan::Aggregate {
            input: Box::new(base_scan),
            group_by: p.group_by,
            group_by_aliases: Vec::new(),
            output_order: Vec::new(),
            aggregates: p.aggregates,
            having: p.having,
            limit: p.limit,
            grouping_sets: p.grouping_sets,
            sort_keys: Vec::new(),
        })
    }

    fn plan_merge(&self, p: MergeParams) -> Result<Vec<SqlPlan>> {
        Err(SqlError::Unsupported {
            detail: format!(
                "MERGE is not supported on columnar collection '{}'",
                p.collection
            ),
        })
    }

    /// Every column is declared at creation and encoded per column.
    fn accepts_undeclared_columns(&self) -> bool {
        false
    }

    /// A bitemporal columnar schema holds the triple at positions 0 to 2.
    fn stores_bitemporal_columns(&self) -> bool {
        true
    }

    /// A columnar row carries its key column under its own name.
    fn row_key_field(&self) -> Option<&'static str> {
        None
    }
}
