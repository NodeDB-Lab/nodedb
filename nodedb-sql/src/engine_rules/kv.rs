// SPDX-License-Identifier: Apache-2.0

//! Engine rules for key-value collections.

use crate::engine_rules::*;
use crate::error::{Result, SqlError};
use crate::types::*;

pub struct KvRules;

impl EngineRules for KvRules {
    fn plan_insert(&self, p: InsertParams) -> Result<Vec<SqlPlan>> {
        // KV INSERT is handled separately via KvInsert plan variant.
        // The caller (dml.rs) builds KvInsert directly because it needs
        // to split key vs value columns. This method handles the case
        // where a generic INSERT reaches KV — which should not happen
        // because dml.rs checks engine type before calling engine_rules.
        // But if it does, we error clearly.
        Err(SqlError::Unsupported {
            detail: format!(
                "INSERT into KV collection '{}' must use the KV insert path",
                p.collection
            ),
        })
    }

    fn plan_insert_select(&self, p: InsertSelectParams) -> Result<Vec<SqlPlan>> {
        Err(SqlError::Unsupported {
            detail: format!(
                "INSERT ... SELECT into key-value collection '{}' is not supported; \
                 the target must be a document collection",
                p.collection
            ),
        })
    }

    fn plan_upsert(&self, _p: UpsertParams) -> Result<Vec<SqlPlan>> {
        // KV upsert is handled via the KvInsert path (KV PUT is naturally an upsert).
        // Same as plan_insert — KV INSERT uses KvInsert which is already upsert semantics.
        Err(SqlError::Unsupported {
            detail: "KV UPSERT must use the KV insert path (KV PUT is naturally an upsert)".into(),
        })
    }

    fn plan_scan(&self, p: ScanParams) -> Result<SqlPlan> {
        // Every KV collection keeps system-time versions. A KV collection
        // has no valid-time columns.
        p.temporal.require_bitemporal(&p.collection, false)?;
        Ok(SqlPlan::Scan {
            collection: p.collection,
            alias: p.alias,
            engine: EngineType::KeyValue,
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
            engine: EngineType::KeyValue,
            key_column: p.key_column,
            key_value: p.key_value,
            projection: p.projection,
        })
    }

    fn plan_update(&self, p: UpdateParams) -> Result<Vec<SqlPlan>> {
        crate::valid_time::refuse_assign(
            &p.collection,
            crate::valid_time::KV_WRITE,
            &p.valid_time,
        )?;
        Ok(vec![SqlPlan::Update {
            collection: p.collection,
            engine: EngineType::KeyValue,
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
        Err(SqlError::Unsupported {
            detail: format!(
                "UPDATE ... FROM is not supported on KV collection '{}'; \
                 KV keys are opaque and cannot participate in cross-table join updates",
                p.collection
            ),
        })
    }

    fn plan_delete(&self, p: DeleteParams) -> Result<Vec<SqlPlan>> {
        Ok(vec![SqlPlan::Delete {
            returning: None,
            collection: p.collection,
            engine: EngineType::KeyValue,
            filters: p.filters,
            target_keys: p.target_keys,
            selection_query: p.selection_query,
            limit: p.limit,
        }])
    }

    fn plan_truncate(&self, p: TruncateParams) -> Result<Vec<SqlPlan>> {
        Ok(vec![SqlPlan::Truncate {
            collection: p.collection,
            engine: EngineType::KeyValue,
            restart_identity: p.restart_identity,
        }])
    }

    /// Each row loads as one INSERT.
    fn plan_bulk_load(&self, _p: BulkLoadParams) -> Result<BulkLoadPlan> {
        Ok(BulkLoadPlan::RowInserts)
    }

    fn plan_aggregate(&self, p: AggregateParams) -> Result<SqlPlan> {
        // An aggregate reads at the statement's system time like a scan.
        p.temporal.require_bitemporal(&p.collection, false)?;
        let base_scan = SqlPlan::Scan {
            collection: p.collection,
            alias: p.alias,
            engine: EngineType::KeyValue,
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
                "MERGE is not supported on key-value collection '{}'",
                p.collection
            ),
        })
    }

    /// The key/value/ttl shape is fixed.
    fn accepts_undeclared_columns(&self) -> bool {
        false
    }

    /// A KV entry holds only its key, value and TTL.
    fn stores_bitemporal_columns(&self) -> bool {
        false
    }

    /// A read row carries the stored key bytes under `key`, beside the body.
    fn row_key_field(&self) -> Option<&'static str> {
        Some("key")
    }

    /// The key/value/ttl triple is the engine's fixed shape, so a collection
    /// carries all three even when the DDL names only the key.
    fn implicit_columns(&self) -> &'static [&'static str] {
        &["key", "value", "ttl"]
    }

    fn value_column_name_is_free(&self) -> bool {
        true
    }
}
