// SPDX-License-Identifier: Apache-2.0

//! Engine rules for schemaless document collections.

use crate::engine_rules::*;
use crate::error::Result;
use crate::types::*;

pub struct SchemalessRules;

/// A document write plan carries each row's valid interval, and an UPDATE's
/// valid-time change, as typed fields. The resolver admits a valid-time
/// column only on a bitemporal collection.
impl EngineRules for SchemalessRules {
    fn plan_insert(&self, p: InsertParams) -> Result<Vec<SqlPlan>> {
        Ok(vec![SqlPlan::Insert(InsertPlan {
            returning: None,
            collection: p.collection,
            engine: EngineType::DocumentSchemaless,
            route: WriteRoute::Document,
            rows: p.rows,
            valid_time: p.valid_time,
            volatile_defaults: p.volatile_defaults,
            if_absent: p.if_absent,
            column_schema: vec![],
            primary_key: p.primary_key,
        })])
    }

    fn plan_insert_select(&self, p: InsertSelectParams) -> Result<Vec<SqlPlan>> {
        Ok(vec![SqlPlan::InsertSelect {
            returning: None,
            target: p.collection,
            source: p.source,
            column_map: p.column_map,
            source_columns: p.source_columns,
        }])
    }

    fn plan_upsert(&self, p: UpsertParams) -> Result<Vec<SqlPlan>> {
        Ok(vec![SqlPlan::Upsert(UpsertPlan {
            returning: None,
            collection: p.collection,
            engine: EngineType::DocumentSchemaless,
            route: WriteRoute::Document,
            rows: p.rows,
            valid_time: p.valid_time,
            volatile_defaults: p.volatile_defaults,
            on_conflict_updates: p.on_conflict_updates,
            on_conflict_valid_time: p.on_conflict_valid_time,
            column_schema: vec![],
            primary_key: p.primary_key,
        })])
    }

    fn plan_scan(&self, mut p: ScanParams) -> Result<SqlPlan> {
        p.temporal.require_bitemporal(&p.collection, p.bitemporal)?;
        // A document scan that evaluates an entry emits only the evaluated
        // columns, so a star beside one moves it to the Control Plane.
        p.projection = crate::planner::cp_projection::star_beside_computed(
            std::mem::take(&mut p.projection),
            &p.window_functions,
        );
        if let Some(plan) =
            crate::engine_rules::try_document_index_lookup(&p, EngineType::DocumentSchemaless)
        {
            return Ok(plan);
        }
        if let Some(plan) =
            crate::engine_rules::try_document_index_range(&p, EngineType::DocumentSchemaless)
        {
            return Ok(plan);
        }
        Ok(SqlPlan::Scan {
            collection: p.collection,
            alias: p.alias,
            engine: EngineType::DocumentSchemaless,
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
            engine: EngineType::DocumentSchemaless,
            key_column: p.key_column,
            key_value: p.key_value,
            projection: p.projection,
        })
    }

    fn plan_update(&self, p: UpdateParams) -> Result<Vec<SqlPlan>> {
        Ok(vec![SqlPlan::Update {
            collection: p.collection,
            engine: EngineType::DocumentSchemaless,
            assignments: p.assignments,
            valid_time: p.valid_time,
            filters: p.filters,
            target_keys: p.target_keys,
            returning: p.returning,
            volatile_defaults: p.volatile_defaults,
            selection_query: p.selection_query,
        }])
    }

    fn plan_update_from(&self, p: UpdateFromParams) -> Result<Vec<SqlPlan>> {
        Ok(vec![SqlPlan::UpdateFrom {
            collection: p.collection,
            engine: EngineType::DocumentSchemaless,
            source: p.source,
            source_alias: p.source_alias,
            target_join_col: p.target_join_col,
            source_join_col: p.source_join_col,
            assignments: p.assignments,
            target_filters: p.target_filters,
            returning: p.returning,
            volatile_defaults: p.volatile_defaults,
        }])
    }

    fn plan_delete(&self, p: DeleteParams) -> Result<Vec<SqlPlan>> {
        Ok(vec![SqlPlan::Delete {
            returning: None,
            collection: p.collection,
            engine: EngineType::DocumentSchemaless,
            filters: p.filters,
            target_keys: p.target_keys,
            selection_query: p.selection_query,
            limit: p.limit,
        }])
    }

    fn plan_merge(&self, p: MergeParams) -> Result<Vec<SqlPlan>> {
        Ok(vec![SqlPlan::Merge(MergePlan {
            target: p.collection,
            engine: EngineType::DocumentSchemaless,
            source: p.source,
            target_join_col: p.target_join_col,
            source_join_col: p.source_join_col,
            source_alias: p.source_alias,
            clauses: p.clauses,
            returning: p.returning,
        })])
    }

    fn plan_truncate(&self, p: TruncateParams) -> Result<Vec<SqlPlan>> {
        Ok(vec![SqlPlan::Truncate {
            collection: p.collection,
            engine: EngineType::DocumentSchemaless,
            restart_identity: p.restart_identity,
        }])
    }

    /// Each row loads as one INSERT.
    fn plan_bulk_load(&self, _p: BulkLoadParams) -> Result<BulkLoadPlan> {
        Ok(BulkLoadPlan::RowInserts)
    }

    fn plan_aggregate(&self, p: AggregateParams) -> Result<SqlPlan> {
        p.temporal.require_bitemporal(&p.collection, p.bitemporal)?;
        let indexed_base = if p.group_by.is_empty() && p.grouping_sets.is_none() {
            let scan_params = ScanParams {
                collection: p.collection.clone(),
                alias: p.alias.clone(),
                filters: p.filters.clone(),
                projection: Vec::new(),
                sort_keys: Vec::new(),
                limit: None,
                offset: 0,
                distinct: false,
                window_functions: Vec::new(),
                indexes: p.indexes,
                temporal: p.temporal,
                bitemporal: p.bitemporal,
                has_auto_tier: p.has_auto_tier,
            };
            crate::engine_rules::try_document_index_lookup(
                &scan_params,
                EngineType::DocumentSchemaless,
            )
        } else {
            None
        };
        let base_scan = indexed_base.unwrap_or_else(|| SqlPlan::Scan {
            collection: p.collection,
            alias: p.alias,
            engine: EngineType::DocumentSchemaless,
            filters: p.filters,
            projection: Vec::new(),
            sort_keys: Vec::new(),
            limit: None,
            offset: 0,
            distinct: false,
            window_functions: Vec::new(),
            temporal: p.temporal,
        });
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

    /// Schemaless documents store fields the schema never declares, so an
    /// undeclared name is a valid read.
    fn accepts_undeclared_columns(&self) -> bool {
        true
    }

    /// A document version keeps its time coordinates outside the body.
    fn stores_bitemporal_columns(&self) -> bool {
        false
    }

    /// A scan row renders its identity under the declared key column.
    fn row_key_field(&self) -> Option<&'static str> {
        None
    }
}

#[cfg(test)]
#[path = "document_schemaless_tests.rs"]
mod tests;
