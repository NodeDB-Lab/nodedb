// SPDX-License-Identifier: BUSL-1.1

//! `SqlPlan::Update` → `PhysicalTask` lowering.

use nodedb_sql::types::{EngineType, Filter, SqlExpr, SqlValue, ValidIntervalAssign};

use crate::bridge::envelope::PhysicalPlan;
use crate::types::TenantId;
use nodedb_physical::physical_plan::*;

use crate::control::planner::sql_plan_convert::convert::ConvertContext;
use crate::control::planner::sql_plan_convert::filter::serialize_filters;
use crate::control::planner::sql_plan_convert::value::{
    assignments_to_update_values, sql_value_to_bytes, sql_value_to_string,
};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

use super::shared::{
    document_collection_is_edge_bearing, document_collection_is_shadowed_clone, pk_effective_filter,
};

/// Parameters for [`convert_update`], bundled to avoid an unwieldy argument
/// list. Fields borrow from the caller exactly as the individual arguments
/// did before this refactor — no new allocations.
pub(in crate::control::planner::sql_plan_convert) struct UpdateParams<'a> {
    pub collection: &'a str,
    pub engine: &'a EngineType,
    pub assignments: &'a [(String, SqlExpr)],
    /// The valid-time change of the SET clause, apart from `assignments`.
    pub valid_time: ValidIntervalAssign,
    pub filters: &'a [Filter],
    pub target_keys: &'a [SqlValue],
    pub returning: bool,
    pub tenant_id: TenantId,
    pub ctx: &'a ConvertContext,
}

pub(in crate::control::planner::sql_plan_convert) fn convert_update(
    params: UpdateParams<'_>,
) -> crate::Result<Vec<PhysicalTask>> {
    let UpdateParams {
        collection,
        engine,
        assignments,
        valid_time,
        filters,
        target_keys,
        returning: _returning,
        tenant_id,
        ctx,
    } = params;
    let collection_key = ctx.collection_key(collection);
    let coll_qualified = crate::control::planner::sql_plan_convert::convert::db_qualified(
        ctx.database_id,
        collection,
    );
    let qualified_collection = nodedb_types::QualifiedCollection::new(ctx.database_id, collection);
    super::super::write_checks::check_not_null_assignments(ctx, collection, assignments)?;
    let collection = coll_qualified.as_str();
    let vshard = collection_key.vshard();
    let filter_bytes = serialize_filters(filters)?;
    let updates = assignments_to_update_values(assignments)?;

    // A declared PRIMARY KEY implies NOT NULL on every key column. Check
    // before any engine dispatch so every engine is covered by one gate
    // during Execute (never Metadata/Describe, where `$N` arrives as `NULL`).
    let declared_key = super::super::declared_key_columns_of(ctx, collection_key)?;
    if !ctx.is_metadata() {
        refuse_null_key_assignment(collection, &declared_key, assignments)?;
    }
    let declared_primary_key = match declared_key.as_slice() {
        [single] => Some(single.clone()),
        _ => None,
    };
    let filtered_keys = super::shared::filter_non_null_keys(target_keys);
    let target_keys = filtered_keys.as_ref();

    if matches!(engine, EngineType::KeyValue) {
        // No document store: a WHERE with no PK still routes to KV, not `DocumentOp::BulkUpdate`.
        if target_keys.is_empty() {
            return Ok(vec![PhysicalTask {
                tenant_id,
                vshard_id: vshard,
                database_id: ctx.database_id,
                plan: PhysicalPlan::Kv(KvOp::PredicateUpdate {
                    collection: qualified_collection.clone(),
                    // Resolved from the catalog before the write is journaled.
                    declared_columns: KvDeclaredColumns::pending(),
                    filters: filter_bytes,
                    updates,
                    rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                    // Attached by `inject_returning_spec` after plan conversion.
                    returning: None,
                    rls_filters: Vec::new(),
                    system_time: nodedb_types::SystemTimeScope::Current,
                }),
                post_set_op: PostSetOp::None,
                txn_id: None,
            }]);
        }
        let mut tasks = Vec::new();
        for key in target_keys {
            let key_bytes = sql_value_to_bytes(key)?;
            // Content-addressed identity: keeps the surrogate the original insert assigned.
            let surrogate = ctx.surrogate_for_pk(collection_key, &key_bytes)?;
            tasks.push(PhysicalTask {
                tenant_id,
                vshard_id: vshard,
                database_id: ctx.database_id,
                plan: PhysicalPlan::Kv(KvOp::FieldSet {
                    collection: qualified_collection.clone(),
                    declared_columns: KvDeclaredColumns::pending(),
                    key: key_bytes,
                    updates: updates.clone(),
                    surrogate,
                    // SQL UPDATE: an absent key is `UPDATE 0`, never a create.
                    if_present: true,
                    // Filled by the RLS injection pass, after plan conversion.
                    rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                    // Attached by `inject_returning_spec` after plan conversion.
                    returning: None,
                    rls_filters: Vec::new(),
                }),
                post_set_op: PostSetOp::None,
                txn_id: None,
            });
        }
        return Ok(tasks);
    }

    // `TimeseriesRules::plan_update` already rejects this; guard keeps other
    // callers from falling through to `DocumentOp::BulkUpdate`.
    if matches!(engine, EngineType::Timeseries) {
        return Err(crate::Error::BadRequest {
            detail: format!(
                "UPDATE is not supported on timeseries collection '{collection}'; \
                 timeseries data is append-only"
            ),
        });
    }

    // No document store: route to ColumnarOp::Update regardless of PK-reduced WHERE.
    if matches!(engine, EngineType::Columnar | EngineType::Spatial) {
        // An expression assignment evaluates per matched row on the Data Plane.
        // PK-targeted WHERE: convert target_keys to an Eq filter on the PK column.
        let effective_filter = pk_effective_filter(filter_bytes, target_keys)?;
        // The columnar update reads valid time from its assignments.
        let updates = assignments_to_update_values(
            &nodedb_sql::valid_time::assignments_with_valid_time(assignments, &valid_time),
        )?;
        return Ok(vec![PhysicalTask {
            tenant_id,
            vshard_id: vshard,
            database_id: ctx.database_id,
            plan: PhysicalPlan::Columnar(ColumnarOp::Update {
                collection: qualified_collection.clone(),
                filters: effective_filter,
                updates,
                system_from: None,
                rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                system_time: nodedb_types::SystemTimeScope::Current,
                returning: None,
                rls_filters: Vec::new(),
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        }]);
    }

    // CRDT UPDATE never falls through to `DocumentOp`, which will bypass convergence.
    let is_crdt = super::super::crdt_gate::document_collection_is_crdt(ctx, collection_key)?;
    // A document version keeps the replaced version's interval except for
    // the bounds this change names. A CRDT row carries the change on its op.
    let valid_change = super::super::valid_time::document_change(&valid_time);
    let identity_column = declared_primary_key
        .as_deref()
        .unwrap_or(nodedb_types::DEFAULT_IDENTITY_COLUMN);
    if is_crdt && target_keys.is_empty() {
        if super::shared::filters_match_only_null_pk(filters, identity_column) {
            return Ok(Vec::new());
        }
        return Err(crate::Error::BadRequest {
            detail: format!(
                "predicate (non-primary-key) UPDATE on CRDT collection '{collection}' is not \
                 supported; target rows by primary key"
            ),
        });
    }
    // CRDT partial-update payload, built once from the literal SET assignments.
    let crdt_fields = if is_crdt {
        // The partial upsert merges these fields into the row stored under
        // each target key, so an identity assignment must name that key.
        if !ctx.is_metadata() {
            for key in target_keys {
                super::super::key_assignment::check_assignments_keep_key(
                    collection,
                    identity_column,
                    assignments,
                    &sql_value_to_string(key),
                )?;
            }
        }
        Some(super::super::crdt_gate::literal_assignments_to_fields_body(
            assignments,
        )?)
    } else {
        None
    };

    // PK-equality UPDATE must not use `PointUpdate` here — it'd leave the mirrored edge stale.
    let edge_bearing = !is_crdt
        && !target_keys.is_empty()
        && document_collection_is_edge_bearing(ctx, collection)?;

    // An UPDATE naming several keys is one unit: UNIQUE and BALANCED hold on
    // its post-state, and it writes all its rows or none. One `PointUpdate`
    // per key judges each row alone and applies each on its own, so a swap is
    // refused and two rows claiming one value both land. `BulkUpdate` judges
    // every matched row before the first write. A clone that reads through to
    // its source copies rows up one point write at a time, so its UPDATE
    // keeps one `PointUpdate` per key.
    let multi_key = !is_crdt
        && target_keys.len() > 1
        && !document_collection_is_shadowed_clone(ctx, collection)?;

    if edge_bearing || multi_key {
        // Reject `Expr` RHS to a reserved edge field: reconciliation diffs against
        // literal SET values only (mirrors the KV `Expr`-RHS rejection).
        if edge_bearing
            && let Some((field, _)) = assignments.iter().find(|(field, expr)| {
                matches!(field.as_str(), "_from" | "_to" | "_type")
                    && !matches!(expr, SqlExpr::Literal(_))
            })
        {
            return Err(crate::Error::BadRequest {
                detail: format!(
                    "expression updates to reserved edge fields (_from, _to, _type) \
                     are not supported on edge-bearing collections (field '{field}'); \
                     use a literal value"
                ),
            });
        }
        let effective_filter = pk_effective_filter(filter_bytes, target_keys)?;
        return Ok(vec![PhysicalTask {
            tenant_id,
            vshard_id: vshard,
            database_id: ctx.database_id,
            plan: PhysicalPlan::Document(DocumentOp::BulkUpdate {
                collection: qualified_collection.clone(),
                filters: effective_filter,
                updates,
                returning: None,
                ollp_predicted_surrogates: None,
                ollp_predicted_edges: None,
                rls_filters: Vec::new(),
                rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                // Filled in by the materialized-sum resolution pass.
                resolved_sum_targets: Vec::new(),
                declared_primary_key,
                system_time: nodedb_types::SystemTimeScope::Current,
                valid_time: valid_change,
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        }]);
    }

    if !target_keys.is_empty() {
        let mut tasks = Vec::new();
        for key in target_keys {
            let pk_string = sql_value_to_string(key);
            let pk_bytes = pk_string.clone().into_bytes();
            let plan = if let Some(fields) = crdt_fields.as_ref() {
                // An upsert CREATES the row when the key is absent, so it owns
                // a real identity and allocates one.
                let surrogate = ctx.surrogate_for_pk(collection_key, &pk_bytes)?;
                PhysicalPlan::Crdt(CrdtOp::DocUpsert {
                    collection: qualified_collection.clone(),
                    document_id: pk_string,
                    fields: fields.clone(),
                    surrogate,
                    partial: true,
                    verb: CrdtWriteVerb::Update,
                    valid_time: valid_change,
                    returning: None,
                    rls_filters: Vec::new(),
                })
            } else {
                // Read-only resolution: an UPDATE creates no row, so it must
                // never mint a binding. An unbound key carries `None`: it
                // affects 0 rows here, and the clone CoW resolver still sees
                // the task and copies the source row up first.
                let surrogate = ctx.surrogate_for_existing_pk(collection_key, &pk_bytes)?;
                PhysicalPlan::Document(DocumentOp::PointUpdate {
                    collection: qualified_collection.clone(),
                    document_id: pk_string,
                    surrogate,
                    pk_bytes,
                    updates: updates.clone(),
                    returning: None,
                    rls_filters: Vec::new(),
                    rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                    resolved_sum_targets: Vec::new(),
                    declared_primary_key: declared_primary_key.clone(),
                    valid_time: valid_change,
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
        // target_keys is empty so the edge-bearing gate above didn't run; re-check via catalog.
        if document_collection_is_edge_bearing(ctx, collection)?
            && let Some((field, _)) = assignments.iter().find(|(field, expr)| {
                matches!(field.as_str(), "_from" | "_to" | "_type")
                    && !matches!(expr, SqlExpr::Literal(_))
            })
        {
            return Err(crate::Error::BadRequest {
                detail: format!(
                    "expression updates to reserved edge fields (_from, _to, _type) \
                     are not supported on edge-bearing collections (field '{field}'); \
                     use a literal value"
                ),
            });
        }
        Ok(vec![PhysicalTask {
            tenant_id,
            vshard_id: vshard,
            database_id: ctx.database_id,
            plan: PhysicalPlan::Document(DocumentOp::BulkUpdate {
                collection: qualified_collection,
                filters: filter_bytes,
                updates,
                returning: None,
                ollp_predicted_surrogates: None,
                ollp_predicted_edges: None,
                rls_filters: Vec::new(),
                rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                // Filled in by the materialized-sum resolution pass.
                resolved_sum_targets: Vec::new(),
                declared_primary_key,
                system_time: nodedb_types::SystemTimeScope::Current,
                valid_time: valid_change,
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        }])
    }
}

/// Refuse an assignment of `NULL` to any declared key column.
fn refuse_null_key_assignment(
    collection: &str,
    declared_key: &[String],
    assignments: &[(String, SqlExpr)],
) -> crate::Result<()> {
    let nulled = assignments.iter().find(|(field, expr)| {
        declared_key.iter().any(|column| column == field)
            && matches!(expr, SqlExpr::Literal(SqlValue::Null))
    });
    match nulled {
        Some((field, _)) => Err(crate::Error::RejectedConstraint {
            collection: collection.to_string(),
            constraint: "not_null".to_string(),
            detail: format!("primary key '{field}' cannot be set to NULL"),
        }),
        None => Ok(()),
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

    fn update_params<'a>(
        collection: &'a str,
        assignments: &'a [(String, SqlExpr)],
        target_keys: &'a [SqlValue],
        returning: bool,
        ctx: &'a ConvertContext,
    ) -> UpdateParams<'a> {
        UpdateParams {
            collection,
            engine: &EngineType::DocumentSchemaless,
            assignments,
            valid_time: ValidIntervalAssign::default(),
            filters: &[],
            target_keys,
            returning,
            tenant_id: TenantId::new(0),
            ctx,
        }
    }

    #[test]
    fn update_set_literal_on_crdt_pk_routes_doc_upsert_partial() {
        let (ctx, _dir) = ctx_with_catalog();
        let assignments = vec![(
            "name".to_string(),
            SqlExpr::Literal(SqlValue::String("bob".to_string())),
        )];
        let keys = vec![SqlValue::String("k1".to_string())];
        let tasks = convert_update(update_params("crdt_coll", &assignments, &keys, false, &ctx))
            .expect("convert_update");
        assert_eq!(tasks.len(), 1);
        match &tasks[0].plan {
            PhysicalPlan::Crdt(CrdtOp::DocUpsert {
                document_id,
                fields,
                partial,
                ..
            }) => {
                assert_eq!(document_id, "k1");
                assert!(partial, "UPDATE SET must be a partial DocUpsert");
                let fields = nodedb_physical::physical_plan::decode_fields_body(fields)
                    .expect("typed fields body");
                assert_eq!(
                    fields.get("name"),
                    Some(&nodedb_types::Value::String("bob".into()))
                );
                assert!(
                    !fields.contains_key("id"),
                    "partial payload must carry only SET fields, got {fields:?}"
                );
            }
            other => panic!("expected partial CrdtOp::DocUpsert, got {other:?}"),
        }
    }

    /// A CRDT UPDATE carries its valid-time change on the op. The change
    /// names only the bound the statement sets, so the other bound stays.
    #[test]
    fn update_of_valid_until_on_crdt_carries_a_partial_change() {
        let (ctx, _dir) = ctx_with_catalog();
        let keys = vec![SqlValue::String("k1".to_string())];
        let mut params = update_params("crdt_coll", &[], &keys, false, &ctx);
        params.valid_time = ValidIntervalAssign {
            from_ms: None,
            until_ms: Some(300),
        };
        let tasks = convert_update(params).expect("convert_update");
        match &tasks[0].plan {
            PhysicalPlan::Crdt(CrdtOp::DocUpsert {
                partial,
                valid_time,
                ..
            }) => {
                assert!(partial, "UPDATE SET must be a partial DocUpsert");
                assert_eq!(
                    *valid_time,
                    ValidTimeChange {
                        from_ms: None,
                        until_ms: Some(300),
                    }
                );
            }
            other => panic!("expected partial CrdtOp::DocUpsert, got {other:?}"),
        }
    }

    #[test]
    fn predicate_update_on_crdt_rejects() {
        let (ctx, _dir) = ctx_with_catalog();
        let assignments = vec![(
            "name".to_string(),
            SqlExpr::Literal(SqlValue::String("bob".to_string())),
        )];
        let err = convert_update(update_params("crdt_coll", &assignments, &[], false, &ctx))
            .expect_err("predicate UPDATE on crdt must reject");
        assert!(matches!(err, crate::Error::BadRequest { .. }));
    }

    #[test]
    fn non_literal_rhs_update_on_crdt_rejects() {
        let (ctx, _dir) = ctx_with_catalog();
        let assignments = vec![(
            "name".to_string(),
            SqlExpr::Column {
                table: None,
                name: "other".to_string(),
            },
        )];
        let keys = vec![SqlValue::String("k1".to_string())];
        let err = convert_update(update_params("crdt_coll", &assignments, &keys, false, &ctx))
            .expect_err("non-literal RHS UPDATE on crdt must reject");
        assert!(matches!(err, crate::Error::BadRequest { .. }));
    }

    #[test]
    fn update_returning_on_crdt_routes_to_doc_upsert() {
        // RETURNING is stripped before planning and re-injected downstream
        // (pgwire `inject_returning_spec` attaches the spec to the CrdtOp, and the
        // DP handler emits the projected rows). So at the convert layer a RETURNING
        // UPDATE on a crdt collection routes to `DocUpsert` exactly like a plain
        // UPDATE — it is NOT rejected. `returning` on the op is `None` here; the
        // spec is attached later at the protocol boundary.
        let (ctx, _dir) = ctx_with_catalog();
        let assignments = vec![(
            "name".to_string(),
            SqlExpr::Literal(SqlValue::String("bob".to_string())),
        )];
        let keys = vec![SqlValue::String("k1".to_string())];
        let tasks = convert_update(update_params("crdt_coll", &assignments, &keys, true, &ctx))
            .expect("UPDATE ... RETURNING on crdt must route, not reject");
        assert_eq!(tasks.len(), 1);
        match &tasks[0].plan {
            PhysicalPlan::Crdt(CrdtOp::DocUpsert {
                partial, returning, ..
            }) => {
                assert!(partial, "UPDATE SET must be a partial DocUpsert");
                assert!(
                    returning.is_none(),
                    "RETURNING spec is attached downstream, not at convert"
                );
            }
            other => panic!("expected partial CrdtOp::DocUpsert, got {other:?}"),
        }
    }
    #[test]
    fn a_null_assignment_to_any_composite_key_column_is_refused() {
        let declared = vec!["region".to_string(), "id".to_string()];
        let set = |field: &str, expr: SqlExpr| vec![(field.to_string(), expr)];
        let refused = refuse_null_key_assignment(
            "c",
            &declared,
            &set("id", SqlExpr::Literal(SqlValue::Null)),
        );
        assert!(matches!(
            refused,
            Err(crate::Error::RejectedConstraint { ref constraint, ref detail, .. })
                if constraint == "not_null" && detail.contains("'id'")
        ));
        assert!(
            refuse_null_key_assignment(
                "c",
                &declared,
                &set("x", SqlExpr::Literal(SqlValue::Null)),
            )
            .is_ok()
        );
        assert!(
            refuse_null_key_assignment(
                "c",
                &declared,
                &set("id", SqlExpr::Literal(SqlValue::Int(2)))
            )
            .is_ok()
        );
    }

    #[test]
    fn metadata_allows_null_pk_assignment_and_execute_refuses_23502() {
        let (mut ctx, _dir) = ctx_with_catalog();
        ctx.purpose = crate::control::planner::sql_plan_convert::PlanningPurpose::Metadata;
        let assignments = vec![("id".to_string(), SqlExpr::Literal(SqlValue::Null))];
        let keys = vec![SqlValue::String("k1".to_string())];
        convert_update(update_params("crdt_coll", &assignments, &keys, true, &ctx))
            .expect("Metadata allows NULL PK assignment placeholder on UPDATE");

        ctx.purpose = crate::control::planner::sql_plan_convert::PlanningPurpose::Execute;
        let err = convert_update(update_params("crdt_coll", &assignments, &keys, true, &ctx))
            .expect_err("Execute must refuse NULL PK assignment");
        assert!(
            matches!(
                err,
                crate::Error::RejectedConstraint { ref constraint, .. }
                    if constraint == "not_null"
            ),
            "unexpected error: {err:?}"
        );
    }
}
