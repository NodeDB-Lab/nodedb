// SPDX-License-Identifier: BUSL-1.1

//! `SqlPlan::Delete` → `PhysicalTask` lowering.

use nodedb_sql::types::{EngineType, Filter, SqlValue};

use crate::bridge::envelope::PhysicalPlan;
use crate::types::TenantId;
use nodedb_physical::physical_plan::*;

use crate::control::planner::sql_plan_convert::convert::ConvertContext;
use crate::control::planner::sql_plan_convert::filter::serialize_filters;
use crate::control::planner::sql_plan_convert::value::{
    sql_value_to_key_bytes, sql_value_to_string,
};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

use super::shared::{
    delete_effective_filter, document_collection_is_edge_bearing,
    document_collection_is_shadowed_clone, pk_effective_filter,
};

pub(in crate::control::planner::sql_plan_convert) fn convert_delete(
    collection: &str,
    engine: &EngineType,
    filters: &[Filter],
    target_keys: &[SqlValue],
    limit: Option<usize>,
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<Vec<PhysicalTask>> {
    let collection_key = ctx.collection_key(collection);
    let coll_qualified = crate::control::planner::sql_plan_convert::convert::db_qualified(
        ctx.database_id,
        collection,
    );
    let qualified_collection = nodedb_types::QualifiedCollection::new(ctx.database_id, collection);
    let collection = coll_qualified.as_str();
    let vshard = collection_key.vshard();
    let filtered_keys = super::shared::filter_non_null_keys(target_keys);
    let target_keys = filtered_keys.as_ref();

    if matches!(engine, EngineType::KeyValue) {
        // A KV collection has no document store; a WHERE with no primary key
        // must still route to the KV engine, not `DocumentOp::BulkDelete`.
        // A limit under the number of keys counts removed rows, and a key can
        // name no row, so the engine picks the rows from the filter.
        if target_keys.is_empty() || limit.is_some_and(|max| max < target_keys.len()) {
            let filter_bytes = serialize_filters(filters)?;
            return Ok(vec![PhysicalTask {
                tenant_id,
                vshard_id: vshard,
                database_id: ctx.database_id,
                plan: PhysicalPlan::Kv(KvOp::PredicateDelete {
                    collection: qualified_collection.clone(),
                    filters: filter_bytes,
                    rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                    // Attached by `inject_returning_spec` after plan conversion.
                    returning: None,
                    rls_filters: Vec::new(),
                    system_time: nodedb_types::SystemTimeScope::Current,
                    limit,
                }),
                post_set_op: PostSetOp::None,
                txn_id: None,
            }]);
        }
        let keys: Vec<Vec<u8>> = target_keys
            .iter()
            .map(sql_value_to_key_bytes)
            .collect::<crate::Result<_>>()?;
        return Ok(vec![PhysicalTask {
            tenant_id,
            vshard_id: vshard,
            database_id: ctx.database_id,
            plan: PhysicalPlan::Kv(KvOp::Delete {
                collection: qualified_collection.clone(),
                keys,
                // Filled by the RLS injection pass, which runs after plan
                // conversion.
                rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                // Attached by `inject_returning_spec` after plan conversion.
                returning: None,
                rls_filters: Vec::new(),
                provenance: None,
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        }]);
    }

    // `TimeseriesRules::plan_delete` already rejects this; this guard keeps
    // the rejection true for any other caller, not a fall-through to
    // `DocumentOp::BulkDelete` over the empty document store.
    if matches!(engine, EngineType::Timeseries) {
        return Err(crate::Error::BadRequest {
            detail: format!(
                "DELETE is not supported on timeseries collection '{collection}'; \
                 expire rows with CREATE RETENTION POLICY"
            ),
        });
    }

    // Columnar and spatial engines have no document store; route to
    // `ColumnarOp::Delete` regardless of whether the WHERE reduces to PK keys
    // (mirrors the columnar/spatial UPDATE routing in `convert_update`). Without
    // this a columnar/spatial DELETE falls through to `DocumentOp::BulkDelete`,
    // which scans the empty document store and matches nothing.
    if matches!(engine, EngineType::Columnar | EngineType::Spatial) {
        let filter_bytes = serialize_filters(filters)?;
        let effective_filter = pk_effective_filter(filter_bytes, target_keys)?;
        return Ok(vec![PhysicalTask {
            tenant_id,
            vshard_id: vshard,
            database_id: ctx.database_id,
            plan: PhysicalPlan::Columnar(ColumnarOp::Delete {
                collection: qualified_collection.clone(),
                filters: effective_filter,
                system_from: None,
                rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                system_time: nodedb_types::SystemTimeScope::Current,
                returning: None,
                rls_filters: Vec::new(),
                limit,
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        }]);
    }

    // CRDT gate: a `crdt = true` collection routes to `CrdtOp::DocDelete`.
    // Only a PK-targeted DELETE is representable; a predicate DELETE is
    // rejected — no silent fallthrough that will bypass CRDT convergence.
    let is_crdt = super::super::crdt_gate::document_collection_is_crdt(ctx, collection_key)?;
    if is_crdt && target_keys.is_empty() {
        if !filters.is_empty() {
            let declared_pk = super::super::declared_primary_key_name(ctx, collection_key)?;
            let identity_column = declared_pk
                .as_deref()
                .unwrap_or(nodedb_types::DEFAULT_IDENTITY_COLUMN);
            if super::shared::filters_match_only_null_pk(filters, identity_column) {
                return Ok(vec![PhysicalTask {
                    tenant_id,
                    vshard_id: vshard,
                    database_id: ctx.database_id,
                    plan: PhysicalPlan::Crdt(CrdtOp::DocDeleteMany {
                        collection: qualified_collection,
                        targets: Vec::new(),
                        returning: None,
                        rls_filters: Vec::new(),
                    }),
                    post_set_op: PostSetOp::None,
                    txn_id: None,
                }]);
            }
        }
        return Err(crate::Error::BadRequest {
            detail: format!(
                "predicate (non-primary-key) DELETE on CRDT collection '{collection}' is not \
                 supported; target rows by primary key"
            ),
        });
    }

    // A predicate delete stages each removed row under its client identity,
    // read from the declared `PRIMARY KEY` column when the DDL names one.
    let declared_primary_key = super::super::declared_primary_key_name(ctx, collection_key)?;

    // Edge-bearing gate: a PK-equality delete on a collection with implicit
    // edges must not lower to a static `PointDelete` — that bypasses OLLP
    // and leaks the edge. Route as `BulkDelete` instead so the edge-bearing
    // gate sends it through the Calvin/OLLP coordinator.
    //
    // A DELETE naming several keys is one unit that removes all its rows or
    // none, so it lowers to one batch op over the key set: `DocDeleteMany` for
    // CRDT collections, or `BulkDelete` in one vShard for plain collections.
    // A clone that reads through to its source copies rows up one point write
    // at a time, so its non-CRDT DELETE keeps one `PointDelete` per key.
    let edge_bearing = !is_crdt
        && !target_keys.is_empty()
        && document_collection_is_edge_bearing(ctx, collection)?;
    let multi_key = !is_crdt
        && target_keys.len() > 1
        && !document_collection_is_shadowed_clone(ctx, collection)?;
    if edge_bearing || multi_key {
        let effective_filter = delete_effective_filter(filters, target_keys)?;
        return Ok(vec![PhysicalTask {
            tenant_id,
            vshard_id: vshard,
            database_id: ctx.database_id,
            plan: PhysicalPlan::Document(DocumentOp::BulkDelete {
                collection: qualified_collection.clone(),
                filters: effective_filter,
                returning: None,
                ollp_predicted_surrogates: None,
                ollp_predicted_edges: None,
                rls_filters: Vec::new(),
                rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                // Filled in by the materialized-sum resolution pass, which
                // recon-scans the rows this predicate matches.
                resolved_sum_targets: Vec::new(),
                declared_primary_key,
                system_time: nodedb_types::SystemTimeScope::Current,
                limit,
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        }]);
    }

    if !target_keys.is_empty() {
        if is_crdt && target_keys.len() > 1 {
            let mut targets = Vec::with_capacity(target_keys.len());
            for key in target_keys {
                let pk_string = sql_value_to_string(key);
                let pk_bytes = pk_string.clone().into_bytes();
                let surrogate = ctx.surrogate_for_existing_pk(collection_key, &pk_bytes)?;
                targets.push(CrdtDeleteTarget {
                    document_id: pk_string,
                    surrogate,
                });
            }
            return Ok(vec![PhysicalTask {
                tenant_id,
                vshard_id: vshard,
                database_id: ctx.database_id,
                plan: PhysicalPlan::Crdt(CrdtOp::DocDeleteMany {
                    collection: qualified_collection,
                    targets,
                    returning: None,
                    rls_filters: Vec::new(),
                }),
                post_set_op: PostSetOp::None,
                txn_id: None,
            }]);
        }
        let mut tasks = Vec::new();
        for key in target_keys {
            let pk_string = sql_value_to_string(key);
            let pk_bytes = pk_string.clone().into_bytes();
            // Read-only resolution: a key this statement never creates must
            // never mint a binding. A delete of an unbound key carries `None`:
            // it affects 0 rows, so the statement still answers `DELETE 0`,
            // and the clone CoW resolver still sees a document task.
            let surrogate = ctx.surrogate_for_existing_pk(collection_key, &pk_bytes)?;
            let plan = if is_crdt {
                PhysicalPlan::Crdt(CrdtOp::DocDelete {
                    collection: qualified_collection.clone(),
                    document_id: pk_string,
                    surrogate,
                    returning: None,
                    rls_filters: Vec::new(),
                })
            } else {
                PhysicalPlan::Document(DocumentOp::PointDelete {
                    collection: qualified_collection.clone(),
                    document_id: pk_string,
                    surrogate,
                    pk_bytes,
                    returning: None,
                    rls_filters: Vec::new(),
                    rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                    resolved_sum_targets: Vec::new(),
                })
            };
            tasks.push(PhysicalTask {
                tenant_id,
                vshard_id: vshard,
                database_id: ctx.database_id,
                plan,
                post_set_op: PostSetOp::None,
                txn_id: None,
            });
        }
        Ok(tasks)
    } else {
        let filter_bytes = serialize_filters(filters)?;
        Ok(vec![PhysicalTask {
            tenant_id,
            vshard_id: vshard,
            database_id: ctx.database_id,
            plan: PhysicalPlan::Document(DocumentOp::BulkDelete {
                collection: qualified_collection,
                filters: filter_bytes,
                returning: None,
                ollp_predicted_surrogates: None,
                ollp_predicted_edges: None,
                rls_filters: Vec::new(),
                rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                // Filled in by the materialized-sum resolution pass, which
                // recon-scans the rows this predicate matches.
                resolved_sum_targets: Vec::new(),
                declared_primary_key,
                system_time: nodedb_types::SystemTimeScope::Current,
                limit,
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        }])
    }
}

#[cfg(test)]
#[path = "delete_tests.rs"]
mod tests;
