// SPDX-License-Identifier: BUSL-1.1

use nodedb_physical::physical_plan::{ValidTimeBounds, row_valid_time};
use nodedb_sql::types::{SqlValue, ValidInterval, WriteRoute};
use nodedb_types::Surrogate;

use crate::bridge::envelope::PhysicalPlan;
use crate::types::TenantId;
use nodedb_physical::physical_plan::*;

use super::super::super::convert::ConvertContext;
use super::super::super::value::{document_row_body, rows_to_msgpack_array};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

use super::composite_identity::{composite_key_columns, schema_key_columns};
use super::identity::{
    columnar_row_surrogates, declared_primary_key_name, is_auto_rowid_pk,
    resolve_doc_identity_with_declared,
};
use super::schema::build_schema_bytes;

/// Bundled arguments for [`convert_insert`].
pub(in super::super::super) struct ConvertInsertArgs<'a> {
    pub collection: &'a str,
    /// The lowering these rows take, decided by `nodedb-sql`.
    pub route: WriteRoute,
    /// Rows with every declared DEFAULT already materialized and every
    /// literal coerced to its declared column type by the planner.
    pub rows: &'a [Vec<(String, SqlValue)>],
    /// The valid interval of each row, one entry per row. A document row
    /// carries it on its op. A columnar-family row already holds it as
    /// cells, so this route reads none of it.
    pub valid_time: &'a [Option<ValidInterval>],
    pub column_schema: &'a [(String, String)],
    pub if_absent: bool,
    pub primary_key: &'a str,
    pub tenant_id: TenantId,
    pub ctx: &'a ConvertContext,
}

pub(in super::super::super) fn convert_insert(
    args: ConvertInsertArgs<'_>,
) -> crate::Result<Vec<PhysicalTask>> {
    let ConvertInsertArgs {
        collection,
        route,
        rows,
        valid_time,
        column_schema,
        if_absent,
        primary_key,
        tenant_id,
        ctx,
    } = args;
    // The name the user wrote, for refusal messages.
    let user_collection = collection;
    let key = ctx.collection_key(collection);
    let coll_qualified = super::super::super::convert::db_qualified(ctx.database_id, collection);
    let qualified_collection = nodedb_types::QualifiedCollection::new(ctx.database_id, collection);
    let collection = coll_qualified.as_str();
    let vshard = key.vshard();
    let mut tasks = Vec::new();
    let mut columnar_rows: Vec<&Vec<(String, SqlValue)>> = Vec::new();

    // Both INSERT routing gates, read from the catalog once for the whole
    // statement (never re-hit per row).
    //
    // `IF NOT EXISTS` (ON CONFLICT DO NOTHING → `if_absent`) cannot be honored by
    // `CrdtOp::DocUpsert`, which is an unconditional LWW full-replace: reject.
    let gates = super::super::balanced_gate::document_collection_write_gates(ctx, key)?;
    // A row that supplies a generated column is refused: the engine computes
    // it on every write.
    super::super::write_checks::refuse_generated_cells(user_collection, &gates.generated, rows)?;
    super::super::write_checks::check_not_null_rows(ctx, user_collection, rows)?;
    let is_crdt = gates.crdt;
    gates.refuse_balanced_crdt("INSERT", user_collection)?;
    let row_valid_times = match route {
        WriteRoute::Document => {
            super::super::valid_time::document_row_bounds(user_collection, rows.len(), valid_time)?
        }
        WriteRoute::ColumnarFamily => Vec::new(),
    };
    // A CRDT row carries its interval beside the body. A row that names
    // none keeps the stored interval, and a fresh row stores all time.
    let crdt_valid_times = match (route, is_crdt) {
        (WriteRoute::Document, true) => super::super::valid_time::document_row_intervals(
            user_collection,
            rows.len(),
            valid_time,
        )?,
        (WriteRoute::Document, false) | (WriteRoute::ColumnarFamily, _) => Vec::new(),
    };
    if is_crdt && if_absent {
        return Err(crate::Error::BadRequest {
            detail: format!(
                "INSERT ... IF NOT EXISTS on CRDT collection '{collection}' is not supported; \
                 CRDT documents converge via last-writer-wins full replace"
            ),
        });
    }

    // A balanced collection's rows are judged as a set, so the statement lowers
    // to ONE page whatever its row count — see `balanced_gate`. Balanced
    // collections with `crdt=true` are refused above so the check is never skipped.
    let is_balanced = gates.balanced;
    // `ON CONFLICT DO NOTHING` skips rows whose key already exists, and which
    // rows those are is decided per row at apply time. A journal that silently
    // loses one leg that way is exactly the unbalanced state the constraint
    // exists to refuse, so the combination is rejected rather than
    // half-honored.
    if is_balanced && if_absent {
        return Err(crate::Error::BadRequest {
            detail: format!(
                "INSERT ... IF NOT EXISTS on BALANCED collection '{collection}' is not \
                 supported; a row skipped on conflict would leave its journal unbalanced"
            ),
        });
    }
    // A multi-row document INSERT lowers to ONE `BatchInsert` page: one
    // Data-Plane request and one commit for the statement, its rows judged
    // as `PointInsert` judges each (a duplicate key refused, or skipped under
    // `ON CONFLICT DO NOTHING`). One task per row costs a round trip and a
    // commit per row. A single-row INSERT stays a `PointInsert`. A CRDT
    // collection converges row by row through `DocUpsert`.
    let paged =
        is_balanced || (!is_crdt && rows.len() > 1 && matches!(route, WriteRoute::Document));
    // Rows of a paged INSERT, accumulated across the loop below and emitted
    // as one `BatchInsert` task after it.
    let mut page_documents: Vec<(String, Vec<u8>)> = Vec::new();
    let mut page_surrogates: Vec<Surrogate> = Vec::new();
    let mut page_valid_times: Vec<ValidTimeBounds> = Vec::new();

    // One catalog read for the whole statement. `_rowid` carries no
    // declaration, so it skips the read.
    let declared_pk = if is_auto_rowid_pk(primary_key) {
        None
    } else {
        declared_primary_key_name(ctx, key)?
    };

    for (index, row) in rows.iter().enumerate() {
        match route {
            WriteRoute::ColumnarFamily => {
                columnar_rows.push(row);
            }
            WriteRoute::Document => {
                let bounds = row_valid_time(&row_valid_times, index)?;
                let value_bytes =
                    document_row_body(row, declared_pk.as_deref().unwrap_or(primary_key))?;
                let (doc_id, surrogate) = resolve_doc_identity_with_declared(
                    ctx,
                    key,
                    primary_key,
                    declared_pk.as_deref(),
                    row,
                )?;
                // One page for the whole statement. The rows of a balanced
                // INSERT are judged together, so they must not be split across
                // one task — one boundary — per row.
                if paged {
                    page_documents.push((doc_id, value_bytes));
                    page_surrogates.push(surrogate);
                    page_valid_times.push(bounds);
                    continue;
                }
                let plan = if is_crdt {
                    let valid_time = crdt_valid_times
                        .get(index)
                        .copied()
                        .ok_or(ValidTimeRowMissing {
                            index,
                            carried: crdt_valid_times.len(),
                        })?
                        .map(ValidTimeChange::replace_with)
                        .unwrap_or_default();
                    PhysicalPlan::Crdt(CrdtOp::DocUpsert {
                        collection: qualified_collection.clone(),
                        document_id: doc_id,
                        fields: super::super::crdt_gate::row_to_fields_body(row)?,
                        surrogate,
                        partial: false,
                        verb: CrdtWriteVerb::Insert,
                        valid_time,
                        returning: None,
                        rls_filters: Vec::new(),
                    })
                } else {
                    PhysicalPlan::Document(DocumentOp::PointInsert {
                        collection: qualified_collection.clone(),
                        document_id: doc_id,
                        value: value_bytes,
                        if_absent,
                        surrogate,
                        // Both filled in after conversion: the RETURNING spec
                        // by the protocol layer's injection pass, the read
                        // filter by the RLS injection pass.
                        returning: None,
                        rls_filters: Vec::new(),
                        // Filled by the materialized-sum resolution pass,
                        // which runs after conversion (it needs the catalog
                        // and, in cluster mode, a routed lookup).
                        resolved_sum_targets: Vec::new(),
                        deferred_sum_targets: Vec::new(),
                        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                        valid_time: bounds,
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
        }
    }

    if !page_documents.is_empty() {
        tasks.push(super::super::balanced_gate::balanced_batch_task(
            super::super::balanced_gate::BalancedBatch {
                // The already-qualified target: qualifying the qualified name
                // a second time names no collection outside `default`.
                collection: &qualified_collection,
                tenant_id,
                vshard,
                documents: page_documents,
                surrogates: page_surrogates,
                if_absent,
                valid_times: page_valid_times,
            },
            ctx.database_id,
        ));
    }

    if !columnar_rows.is_empty() {
        let payload = rows_to_msgpack_array(&columnar_rows)?;
        // `ON CONFLICT DO NOTHING` means skip, not refuse: `if_absent` keeps
        // `InsertIfAbsent` regardless of the declared key. A declared
        // `PRIMARY KEY` means uniqueness on every column: refuse a duplicate.
        // With no declared key, rows are minted, so there is no key to
        // enforce.
        // A composite key is declared too, on every key column.
        let composite_key = composite_key_columns(ctx, key)?;
        let intent = if if_absent {
            ColumnarInsertIntent::InsertIfAbsent
        } else if declared_pk.is_some() || !composite_key.is_empty() {
            ColumnarInsertIntent::InsertUnique
        } else {
            ColumnarInsertIntent::Insert
        };
        let surrogates = columnar_row_surrogates(
            ctx,
            key,
            &columnar_rows,
            primary_key,
            declared_pk.as_deref(),
            &composite_key,
        )?;
        let schema_bytes = build_schema_bytes(
            column_schema,
            &schema_key_columns(declared_pk.as_deref(), &composite_key),
            primary_key,
        );
        tasks.push(PhysicalTask {
            tenant_id,
            vshard_id: vshard,
            database_id: ctx.database_id,
            plan: PhysicalPlan::Columnar(ColumnarOp::Insert {
                collection: qualified_collection.clone(),
                payload,
                format: "msgpack".into(),
                intent,
                on_conflict_updates: Vec::new(),
                surrogates,
                schema_bytes,
                provenance: None,
                wal_lsn: None,
                system_from: None,
                restored_versions: Vec::new(),
                rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                // Both slots are filled by later passes over the built plan —
                // `inject_returning_spec` from the statement's RETURNING list,
                // and the row-level-security injector from the collection's read
                // policy. Filling either here will duplicate a decision that
                // has one owner.
                returning: None,
                rls_filters: Vec::new(),
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        });
    }

    Ok(tasks)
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
            let mut balanced_crdt = StoredCollection::stamped_for_test(0, "balanced_crdt", "owner");
            balanced_crdt.crdt = true;
            balanced_crdt.balanced =
                Some(crate::control::security::catalog::BalancedConstraintDef {
                    group_key_column: "txn_id".into(),
                    debit_value: "DEBIT".into(),
                    credit_value: "CREDIT".into(),
                    amount_column: "amount".into(),
                    entry_type_column: "side".into(),
                });
            catalog
                .put_collection(crate::types::DatabaseId::DEFAULT, &balanced_crdt)
                .expect("put balanced crdt collection");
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

    fn crdt_row(id: &str) -> Vec<(String, SqlValue)> {
        vec![
            ("id".to_string(), SqlValue::String(id.to_string())),
            ("name".to_string(), SqlValue::String("alice".to_string())),
        ]
    }

    #[test]
    fn insert_into_crdt_collection_routes_doc_upsert() {
        let (ctx, _dir) = ctx_with_catalog();
        let rows = vec![crdt_row("k1")];
        let tasks = convert_insert(ConvertInsertArgs {
            collection: "crdt_coll",
            route: WriteRoute::Document,
            rows: &rows,
            valid_time: &[None],
            column_schema: &[],
            if_absent: false,
            primary_key: "id",
            tenant_id: TenantId::new(0),
            ctx: &ctx,
        })
        .expect("convert_insert");
        assert_eq!(tasks.len(), 1);
        match &tasks[0].plan {
            PhysicalPlan::Crdt(CrdtOp::DocUpsert {
                document_id,
                fields,
                partial,
                ..
            }) => {
                assert_eq!(document_id, "k1");
                assert!(!partial, "INSERT must be a full-replace DocUpsert");
                let fields = nodedb_physical::physical_plan::decode_fields_body(fields)
                    .expect("typed fields body");
                assert_eq!(
                    fields.get("name"),
                    Some(&nodedb_types::Value::String("alice".into()))
                );
            }
            other => panic!("expected CrdtOp::DocUpsert, got {other:?}"),
        }
    }

    #[test]
    fn insert_into_non_crdt_collection_routes_point_insert() {
        let (ctx, _dir) = ctx_with_catalog();
        let rows = vec![crdt_row("k1")];
        let tasks = convert_insert(ConvertInsertArgs {
            collection: "plain",
            route: WriteRoute::Document,
            rows: &rows,
            valid_time: &[Some(ValidInterval {
                from_ms: 10,
                until_ms: Some(20),
            })],
            column_schema: &[],
            if_absent: false,
            primary_key: "id",
            tenant_id: TenantId::new(0),
            ctx: &ctx,
        })
        .expect("convert_insert");
        assert_eq!(tasks.len(), 1);
        match &tasks[0].plan {
            PhysicalPlan::Document(DocumentOp::PointInsert {
                value, valid_time, ..
            }) => {
                assert_eq!(
                    *valid_time,
                    ValidTimeBounds {
                        from_ms: 10,
                        until_ms: 20
                    },
                    "the op carries the row's interval"
                );
                let body = nodedb_types::value_from_msgpack(value).expect("msgpack body");
                let nodedb_types::Value::Object(fields) = body else {
                    panic!("the body is an object");
                };
                assert!(
                    !fields.contains_key("_ts_valid_from")
                        && !fields.contains_key("_ts_valid_until"),
                    "the body never holds the valid-time columns"
                );
            }
            other => panic!("non-crdt INSERT must remain a PointInsert, got {other:?}"),
        }
    }

    /// A CRDT row carries the interval it names on its op, never in its
    /// fields. A row that names none keeps the stored interval.
    #[test]
    fn a_crdt_insert_carries_each_row_interval_on_its_op() {
        let (ctx, _dir) = ctx_with_catalog();
        let rows = vec![crdt_row("k1"), crdt_row("k2")];
        let tasks = convert_insert(ConvertInsertArgs {
            collection: "crdt_coll",
            route: WriteRoute::Document,
            rows: &rows,
            valid_time: &[
                Some(ValidInterval {
                    from_ms: 10,
                    until_ms: None,
                }),
                None,
            ],
            column_schema: &[],
            if_absent: false,
            primary_key: "id",
            tenant_id: TenantId::new(0),
            ctx: &ctx,
        })
        .expect("convert_insert");
        let carried: Vec<ValidTimeChange> = tasks
            .iter()
            .map(|task| match &task.plan {
                PhysicalPlan::Crdt(CrdtOp::DocUpsert {
                    fields, valid_time, ..
                }) => {
                    let fields = nodedb_physical::physical_plan::decode_fields_body(fields)
                        .expect("typed fields body");
                    assert!(
                        !fields.contains_key("_ts_valid_from")
                            && !fields.contains_key("_ts_valid_until"),
                        "the fields never hold the valid-time columns"
                    );
                    *valid_time
                }
                other => panic!("expected CrdtOp::DocUpsert, got {other:?}"),
            })
            .collect();
        assert_eq!(
            carried,
            vec![
                ValidTimeChange {
                    from_ms: Some(10),
                    until_ms: Some(i64::MAX),
                },
                ValidTimeChange::default(),
            ]
        );
    }

    /// A multi-row document INSERT lowers to one page that keeps the
    /// statement's conflict behaviour; a CRDT collection stays row by row.
    #[test]
    fn a_multi_row_insert_lowers_to_one_page() {
        let (ctx, _dir) = ctx_with_catalog();
        let rows = vec![crdt_row("k1"), crdt_row("k2"), crdt_row("k3")];
        let valid_time = [
            None,
            Some(ValidInterval {
                from_ms: 5,
                until_ms: None,
            }),
            None,
        ];
        for if_absent in [false, true] {
            let tasks = convert_insert(ConvertInsertArgs {
                collection: "plain",
                route: WriteRoute::Document,
                rows: &rows,
                valid_time: &valid_time,
                column_schema: &[],
                if_absent,
                primary_key: "id",
                tenant_id: TenantId::new(0),
                ctx: &ctx,
            })
            .expect("convert_insert");
            assert_eq!(tasks.len(), 1, "one task for the statement");
            match &tasks[0].plan {
                PhysicalPlan::Document(DocumentOp::BatchInsert {
                    documents,
                    surrogates,
                    if_absent: page_if_absent,
                    valid_times,
                    ..
                }) => {
                    assert_eq!(documents.len(), 3);
                    assert_eq!(surrogates.len(), 3);
                    assert_eq!(*page_if_absent, if_absent);
                    assert_eq!(
                        valid_times,
                        &vec![
                            ValidTimeBounds::ALL_TIME,
                            ValidTimeBounds {
                                from_ms: 5,
                                until_ms: i64::MAX
                            },
                            ValidTimeBounds::ALL_TIME,
                        ],
                        "each row keeps its own interval"
                    );
                }
                other => panic!("expected one BatchInsert page, got {other:?}"),
            }
        }

        let crdt = convert_insert(ConvertInsertArgs {
            collection: "crdt_coll",
            route: WriteRoute::Document,
            rows: &rows,
            valid_time: &[None, None, None],
            column_schema: &[],
            if_absent: false,
            primary_key: "id",
            tenant_id: TenantId::new(0),
            ctx: &ctx,
        })
        .expect("convert_insert");
        assert_eq!(crdt.len(), 3, "a CRDT collection converges row by row");
    }

    /// A page outside `default` names its target qualified once, as a
    /// `PointInsert` does. Qualifying the qualified name again named no
    /// collection, so the rows landed nowhere the collection reads.
    #[test]
    fn a_page_outside_default_names_its_target_qualified_once() {
        let (mut ctx, _dir) = ctx_with_catalog();
        let db = crate::types::DatabaseId::new(5);
        ctx.database_id = db;
        let rows = vec![crdt_row("k1"), crdt_row("k2")];
        let tasks = convert_insert(ConvertInsertArgs {
            collection: "plain",
            route: WriteRoute::Document,
            rows: &rows,
            valid_time: &[None, None],
            column_schema: &[],
            if_absent: false,
            primary_key: "id",
            tenant_id: TenantId::new(0),
            ctx: &ctx,
        })
        .expect("convert_insert");
        match &tasks[0].plan {
            PhysicalPlan::Document(DocumentOp::BatchInsert { collection, .. }) => {
                assert_eq!(
                    collection,
                    &nodedb_types::QualifiedCollection::new(db, "plain")
                );
            }
            other => panic!("expected one BatchInsert page, got {other:?}"),
        }
    }

    #[test]
    fn insert_into_balanced_crdt_collection_returns_unsupported() {
        let (ctx, _dir) = ctx_with_catalog();
        let rows = vec![vec![
            ("id".to_string(), SqlValue::String("j1".into())),
            ("txn_id".to_string(), SqlValue::String("t1".into())),
            ("side".to_string(), SqlValue::String("DEBIT".into())),
            ("amount".to_string(), SqlValue::Int(100)),
        ]];
        let err = convert_insert(ConvertInsertArgs {
            collection: "balanced_crdt",
            route: WriteRoute::Document,
            rows: &rows,
            valid_time: &[None],
            column_schema: &[],
            if_absent: false,
            primary_key: "id",
            tenant_id: TenantId::new(0),
            ctx: &ctx,
        })
        .unwrap_err();
        assert!(
            matches!(err, crate::Error::FeatureNotSupported { .. }),
            "expected FeatureNotSupported for BALANCED + crdt=true, got {err:?}"
        );
    }
}
