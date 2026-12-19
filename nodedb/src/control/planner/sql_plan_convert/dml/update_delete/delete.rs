// SPDX-License-Identifier: BUSL-1.1

//! `SqlPlan::Delete` → `PhysicalTask` lowering.

use nodedb_sql::types::{EngineType, Filter, SqlValue};

use crate::bridge::envelope::PhysicalPlan;
use crate::types::TenantId;
use nodedb_physical::physical_plan::*;

use crate::control::planner::sql_plan_convert::convert::ConvertContext;
use crate::control::planner::sql_plan_convert::filter::serialize_filters;
use crate::control::planner::sql_plan_convert::value::{sql_value_to_bytes, sql_value_to_string};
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
    let mut target_keys = filtered_keys.as_ref();
    if let Some(max) = limit
        && target_keys.len() > max
    {
        target_keys = &target_keys[..max];
    }

    if matches!(engine, EngineType::KeyValue) {
        // A KV collection has no document store; a WHERE with no primary key
        // must still route to the KV engine, not `DocumentOp::BulkDelete`.
        if target_keys.is_empty() {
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
            .map(sql_value_to_bytes)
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
mod tests {
    use super::*;
    use std::sync::Arc;

    use crate::control::security::catalog::StoredCollection;
    use crate::control::security::credential::CredentialStore;

    /// Build a `ConvertContext` whose credential store carries a catalog with
    /// three collections under tenant 0 / DEFAULT database: `edges`
    /// (`has_implicit_edges = true`), `plain` (all flags false), and `crdt_coll`
    /// (`crdt = true`). The returned `TempDir` must be kept alive for the lifetime
    /// of the context (it backs the catalog's redb file).
    fn ctx_with_catalog() -> (ConvertContext, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let store =
            CredentialStore::open(&dir.path().join("system.redb")).expect("open credential store");
        {
            let catalog = store.catalog();
            let mut edges = StoredCollection::stamped_for_test(0, "edges", "owner");
            edges.has_implicit_edges = true;
            catalog
                .put_collection(crate::types::DatabaseId::DEFAULT, &edges)
                .expect("put edges collection");
            let plain = StoredCollection::stamped_for_test(0, "plain", "owner");
            catalog
                .put_collection(crate::types::DatabaseId::DEFAULT, &plain)
                .expect("put plain collection");
            let mut crdt_coll = StoredCollection::stamped_for_test(0, "crdt_coll", "owner");
            crdt_coll.crdt = true;
            catalog
                .put_collection(crate::types::DatabaseId::DEFAULT, &crdt_coll)
                .expect("put crdt collection");
        }

        let ctx = ConvertContext {
            purpose: crate::control::planner::sql_plan_convert::PlanningPurpose::Execute,
            retention_registry: None,
            array_catalog: None,
            credentials: Some(Arc::new(store)),
            surrogate_assigner:
                crate::control::planner::sql_plan_convert::test_support::test_assigner(),
            bitemporal_retention_registry: None,
            max_vector_dim: 0,
            force_shuffle_join: false,
            shuffle_num_parts: 0,
            force_shuffle_agg: false,
            shuffle_agg_num_parts: 0,
            broadcast_threshold_bytes: 8 * 1024 * 1024,
            shuffle_agg_threshold: 10_000,
            prefetched: Default::default(),
            reads_txn_snapshot: false,
            database_id: crate::types::DatabaseId::DEFAULT,
            tenant_id: crate::types::TenantId::new(0),
        };
        (ctx, dir)
    }

    #[test]
    fn pk_delete_on_edge_bearing_collection_routes_bulk_delete() {
        let (ctx, _dir) = ctx_with_catalog();
        let keys = vec![SqlValue::String("edge_3".to_string())];
        let tasks = convert_delete(
            "edges",
            &EngineType::DocumentSchemaless,
            &[],
            &keys,
            None,
            TenantId::new(0),
            &ctx,
        )
        .expect("convert_delete");
        assert_eq!(tasks.len(), 1);
        match &tasks[0].plan {
            PhysicalPlan::Document(DocumentOp::BulkDelete { filters, .. }) => {
                // Synthesized PK filter is never empty for a non-empty target_keys.
                assert!(
                    !filters.is_empty(),
                    "edge-bearing PK delete must carry a non-empty filter"
                );
            }
            other => panic!("expected BulkDelete, got {other:?}"),
        }
    }

    #[test]
    fn pk_delete_on_non_edge_collection_routes_point_delete() {
        let (ctx, _dir) = ctx_with_catalog();
        let keys = vec![SqlValue::String("row_1".to_string())];
        let tasks = convert_delete(
            "plain",
            &EngineType::DocumentSchemaless,
            &[],
            &keys,
            None,
            TenantId::new(0),
            &ctx,
        )
        .expect("convert_delete");
        assert_eq!(tasks.len(), 1);
        assert!(
            matches!(
                &tasks[0].plan,
                PhysicalPlan::Document(DocumentOp::PointDelete { .. })
            ),
            "non-edge-bearing PK delete must remain a PointDelete"
        );
    }

    #[test]
    fn several_key_delete_routes_one_bulk_delete() {
        let (ctx, _dir) = ctx_with_catalog();
        let keys = vec![
            SqlValue::String("a".to_string()),
            SqlValue::String("b".to_string()),
        ];
        let tasks = convert_delete(
            "plain",
            &EngineType::DocumentSchemaless,
            &[],
            &keys,
            None,
            TenantId::new(0),
            &ctx,
        )
        .expect("convert_delete");
        assert_eq!(tasks.len(), 1, "one task carries the whole key set");
        match &tasks[0].plan {
            PhysicalPlan::Document(DocumentOp::BulkDelete { filters, .. }) => {
                assert!(!filters.is_empty(), "the key set rides in the filter");
            }
            other => panic!("expected BulkDelete, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn several_key_delete_on_crdt_routes_one_doc_delete_many() {
        let (ctx, _dir) = ctx_with_catalog();
        let bound_a = ctx
            .surrogate_assigner
            .assign(ctx.collection_key("crdt_coll"), ctx.tenant_id, b"a")
            .await
            .expect("bind a");
        let keys = vec![
            SqlValue::String("a".to_string()),
            SqlValue::String("b".to_string()),
        ];
        let tasks = convert_delete(
            "crdt_coll",
            &EngineType::DocumentSchemaless,
            &[],
            &keys,
            None,
            TenantId::new(0),
            &ctx,
        )
        .expect("convert_delete");
        assert_eq!(tasks.len(), 1, "multi-key CRDT delete emits one batch task");
        match &tasks[0].plan {
            PhysicalPlan::Crdt(CrdtOp::DocDeleteMany {
                collection,
                targets,
                returning,
                rls_filters,
            }) => {
                assert_eq!(collection.as_str(), "crdt_coll");
                assert_eq!(
                    targets,
                    &vec![
                        CrdtDeleteTarget {
                            document_id: "a".to_string(),
                            surrogate: Some(bound_a),
                        },
                        CrdtDeleteTarget {
                            document_id: "b".to_string(),
                            surrogate: None,
                        },
                    ]
                );
                assert_eq!(*returning, None);
                assert!(rls_filters.is_empty());
            }
            other => panic!("expected CrdtOp::DocDeleteMany, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn delete_by_pk_on_crdt_routes_doc_delete() {
        let (ctx, _dir) = ctx_with_catalog();
        // The row exists: its key is bound, as the insert that created it
        // bound it.
        let bound = ctx
            .surrogate_assigner
            .assign(ctx.collection_key("crdt_coll"), ctx.tenant_id, b"k1")
            .await
            .expect("bind k1");
        let keys = vec![SqlValue::String("k1".to_string())];
        let tasks = convert_delete(
            "crdt_coll",
            &EngineType::DocumentSchemaless,
            &[],
            &keys,
            None,
            TenantId::new(0),
            &ctx,
        )
        .expect("convert_delete");
        assert_eq!(tasks.len(), 1);
        match &tasks[0].plan {
            PhysicalPlan::Crdt(CrdtOp::DocDelete {
                document_id,
                surrogate,
                ..
            }) => {
                assert_eq!(document_id, "k1");
                assert_eq!(*surrogate, Some(bound));
            }
            other => panic!("expected CrdtOp::DocDelete, got {other:?}"),
        }
    }

    /// A key no row holds still plans its delete, so the statement answers
    /// `DELETE 0`. The delete carries no surrogate and mints no binding.
    #[test]
    fn delete_of_an_unbound_crdt_key_plans_a_delete_matching_nothing() {
        let (ctx, _dir) = ctx_with_catalog();
        let keys = vec![SqlValue::String("ghost".to_string())];
        let tasks = convert_delete(
            "crdt_coll",
            &EngineType::DocumentSchemaless,
            &[],
            &keys,
            None,
            TenantId::new(0),
            &ctx,
        )
        .expect("convert_delete");
        assert_eq!(tasks.len(), 1);
        match &tasks[0].plan {
            PhysicalPlan::Crdt(CrdtOp::DocDelete {
                document_id,
                surrogate,
                ..
            }) => {
                assert_eq!(document_id, "ghost");
                assert_eq!(*surrogate, None);
            }
            other => panic!("expected CrdtOp::DocDelete, got {other:?}"),
        }
        assert_eq!(
            ctx.surrogate_for_existing_pk(ctx.collection_key("crdt_coll"), b"ghost")
                .expect("lookup"),
            None,
            "planning the delete bound no key"
        );
    }

    #[test]
    fn predicate_delete_on_crdt_rejects() {
        let (ctx, _dir) = ctx_with_catalog();
        let err = convert_delete(
            "crdt_coll",
            &EngineType::DocumentSchemaless,
            &[],
            &[],
            None,
            TenantId::new(0),
            &ctx,
        )
        .expect_err("predicate DELETE on crdt must reject");
        assert!(matches!(err, crate::Error::BadRequest { .. }));
    }

    #[test]
    fn delete_limit_truncates_target_keys_and_threads_into_bulk_delete() {
        let (ctx, _dir) = ctx_with_catalog();
        let keys = vec![
            SqlValue::String("a".to_string()),
            SqlValue::String("b".to_string()),
            SqlValue::String("c".to_string()),
        ];
        let tasks = convert_delete(
            "plain",
            &EngineType::DocumentSchemaless,
            &[],
            &keys,
            Some(1),
            TenantId::new(0),
            &ctx,
        )
        .expect("convert_delete with limit 1");
        assert_eq!(tasks.len(), 1);
        assert!(matches!(
            &tasks[0].plan,
            PhysicalPlan::Document(DocumentOp::PointDelete { document_id, .. })
                if document_id == "a"
        ));

        let pred_tasks = convert_delete(
            "plain",
            &EngineType::DocumentSchemaless,
            &[],
            &[],
            Some(2),
            TenantId::new(0),
            &ctx,
        )
        .expect("convert_delete predicate with limit 2");
        assert_eq!(pred_tasks.len(), 1);
        assert!(matches!(
            &pred_tasks[0].plan,
            PhysicalPlan::Document(DocumentOp::BulkDelete { limit: Some(2), .. })
        ));
    }
}
