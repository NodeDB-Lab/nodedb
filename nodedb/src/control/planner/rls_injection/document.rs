// SPDX-License-Identifier: BUSL-1.1

//! RLS resolution for document-engine operations.

use nodedb_physical::physical_plan::DocumentOp;

use super::context::RlsCtx;

/// Exhaustive over [`DocumentOp`] so a new document operation forces a
/// decision between injecting, refusing, and no-op.
pub(super) fn inject_document(ctx: &RlsCtx<'_>, op: &mut DocumentOp) -> crate::Result<()> {
    match op {
        // Inject: policy travels in `rls_filters`, separate from `filters`, so
        // the handler evaluates RLS fail-closed before user WHERE predicates.
        DocumentOp::Scan {
            collection,
            rls_filters,
            ..
        } => ctx.set_post_filters(collection, rls_filters),

        // Inject: fetched bodies run `rls_filters` fail-closed before `filters`.
        DocumentOp::IndexedFetch {
            collection,
            rls_filters,
            ..
        } => ctx.set_post_filters(collection, rls_filters),

        // Inject: no pushdown slot, so the handler evaluates post-fetch. An
        // excluded row reads back as absent, not distinguishably denied.
        DocumentOp::PointGet {
            collection,
            rls_filters,
            ..
        }
        | DocumentOp::RangeScan {
            collection,
            rls_filters,
            ..
        } => ctx.set_post_filters(collection, rls_filters),

        // Inject both: read filter for `RETURNING`, write predicate ships
        // to the Data Plane since the image exists only after the read.
        DocumentOp::PointDelete {
            collection,
            rls_filters,
            rls_write_check,
            ..
        }
        | DocumentOp::PointUpdate {
            collection,
            rls_filters,
            rls_write_check,
            ..
        }
        | DocumentOp::BulkUpdate {
            collection,
            rls_filters,
            rls_write_check,
            ..
        }
        | DocumentOp::BulkDelete {
            collection,
            rls_filters,
            rls_write_check,
            ..
        } => {
            ctx.set_post_filters(collection, rls_filters)?;
            ctx.set_write_check(collection, rls_write_check)
        }

        // Every row returned or written belongs to the TARGET, so the
        // target's policy gates both halves. The source is a read like any
        // SELECT: its own read policy narrows the rows the join sees.
        DocumentOp::UpdateFromJoin {
            target_collection: collection,
            source,
            rls_filters,
            rls_write_check,
            ..
        }
        | DocumentOp::Merge {
            target_collection: collection,
            source,
            rls_filters,
            rls_write_check,
            ..
        } => {
            ctx.set_post_filters(collection, rls_filters)?;
            ctx.set_write_check(collection, rls_write_check)?;
            inject_row_source(ctx, source)
        }

        // Refuse: returns index entries rather than rows, so there is no row
        // body to evaluate a policy against.
        DocumentOp::IndexLookup { collection, .. } => ctx.refuse_if_policy(
            collection,
            "the lookup returns index entries, not row bodies, so the row filter has nothing to \
             evaluate against",
        ),

        // Refuse: a scalar count carries no row for the filter to test, and
        // the row set itself (not a column value) is what RLS restricts.
        DocumentOp::EstimateCount { collection, .. } => ctx.refuse_if_policy(
            collection,
            "the estimate is a row count, which the row filter cannot be evaluated against",
        ),

        // Refuse: streams raw triples with no filter slot — every stored
        // body will be copied regardless of policy.
        DocumentOp::MaterializeScan { collection, .. } => ctx.refuse_if_policy(
            collection,
            "the materializing scan streams raw stored bodies through a cursor payload that \
             carries no row filter",
        ),

        // Materialization decides the stored row, so its policy travels to apply.
        DocumentOp::PointPut {
            collection,
            rls_filters,
            rls_write_check,
            ..
        }
        | DocumentOp::PointInsert {
            collection,
            rls_filters,
            rls_write_check,
            ..
        }
        | DocumentOp::BatchInsert {
            collection,
            rls_filters,
            rls_write_check,
            ..
        } => {
            ctx.set_write_check(collection, rls_write_check)?;
            ctx.set_post_filters(collection, rls_filters)
        }

        // Ship the predicate: the conflict-merged body doesn't exist until
        // the handler reads the stored row.
        DocumentOp::Upsert {
            collection,
            rls_write_check,
            rls_filters,
            ..
        }
        | DocumentOp::BatchUpsert {
            collection,
            rls_write_check,
            rls_filters,
            ..
        } => {
            ctx.set_write_check(collection, rls_write_check)?;
            ctx.set_post_filters(collection, rls_filters)
        }

        // Refuse a target write policy: the rows come from a read resolved
        // after this pass, so the plan carries no image to evaluate. Inject
        // the source's read policy: the copy reads only rows a SELECT by the
        // same identity would return. The target's read policy gates the
        // rows `RETURNING` answers.
        DocumentOp::InsertSelect {
            target_collection,
            source,
            rls_filters,
            ..
        } => {
            ctx.refuse_if_write_policy(
                target_collection,
                "the inserted rows are produced by a read resolved after planning, so the plan \
                 carries no row image",
            )?;
            ctx.set_post_filters(target_collection, rls_filters)?;
            inject_row_source(ctx, source)
        }

        // Refuse: removes every row without reading one, so no image the
        // policy can be evaluated against exists.
        DocumentOp::Truncate { collection, .. } => ctx.refuse_if_write_policy(
            collection,
            "a truncate removes every row without reading one, so no row image is available",
        ),

        // No-op: DDL writes no user row; authorized by the permission check
        // that precedes this pass.
        DocumentOp::Register { .. }
        | DocumentOp::RegisterBatch(_)
        | DocumentOp::DropIndex { .. }
        | DocumentOp::BackfillIndex { .. } => Ok(()),

        // No-op: carries no user identity — its admission was already
        // decided when the SOURCE row it derives from was admitted.
        DocumentOp::ApplyBalanceDelta { .. } => Ok(()),

        // No-op: already decided by the resolve pass; re-injecting will
        // replace a verdict with a predicate no applying node can decide.
        DocumentOp::ResolvedWrite { .. } => Ok(()),

        // Recurse: the wrapped op is the intercepted write verbatim.
        DocumentOp::ResolveWrite(inner) => inject_document(ctx, inner),
    }
}

/// Inject the read policy of an orchestrated write's source: into a page
/// source's `rls_filters` slot, or through the whole query plan, as for any read.
fn inject_row_source(
    ctx: &RlsCtx<'_>,
    source: &mut nodedb_physical::physical_plan::RowSource,
) -> crate::Result<()> {
    match source {
        nodedb_physical::physical_plan::RowSource::DocumentPages(page) => {
            ctx.set_post_filters(&page.collection, &mut page.rls_filters)
        }
        nodedb_physical::physical_plan::RowSource::Query(query) => {
            super::plan::walk(ctx, &mut query.plan)
        }
    }
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::DocumentOp;

    use super::super::plan::test_support::{
        assert_refused, assert_write_refused, inject, inject_without_policy, store_with_predicate,
        store_with_read_policy, store_with_write_policy,
    };
    use crate::bridge::envelope::PhysicalPlan;
    use crate::control::security::predicate::{CompareOp, PredicateValue, RlsPredicate};
    use crate::control::security::rls::PolicyType;

    fn page_source(collection: &str) -> nodedb_physical::physical_plan::RowSource {
        nodedb_physical::physical_plan::RowSource::DocumentPages(
            nodedb_physical::physical_plan::DocumentPageSource {
                collection: nodedb_types::QualifiedCollection::new(
                    nodedb_types::DatabaseId::DEFAULT,
                    collection,
                ),
                filters: Vec::new(),
                rls_filters: Vec::new(),
                system_time: nodedb_types::SystemTimeScope::Current,
                offset: 0,
                limit: None,
                column_map: Vec::new(),
            },
        )
    }

    /// The source of an INSERT ... SELECT carries its read policy, so the
    /// copy reads only the rows a SELECT by the same identity returns.
    #[test]
    fn insert_select_page_source_receives_the_source_read_policy() {
        let store = store_with_read_policy("source");
        let mut plan = PhysicalPlan::Document(DocumentOp::InsertSelect {
            target_collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "target",
            ),
            source: page_source("source"),
            returning: None,
            rls_filters: Vec::new(),
        });
        inject(&mut plan, &store).expect("inject source read policy");
        let PhysicalPlan::Document(DocumentOp::InsertSelect {
            source: nodedb_physical::physical_plan::RowSource::DocumentPages(page),
            ..
        }) = plan
        else {
            panic!("plan shape changed");
        };
        assert!(
            !page.rls_filters.is_empty(),
            "source rls_filters must carry RLS"
        );
    }

    /// A target write policy refuses INSERT ... SELECT: the plan carries no
    /// row image to admit.
    #[test]
    fn insert_select_is_refused_under_a_target_write_policy() {
        let store = store_with_write_policy("target");
        let mut plan = PhysicalPlan::Document(DocumentOp::InsertSelect {
            target_collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "target",
            ),
            source: page_source("source"),
            returning: None,
            rls_filters: Vec::new(),
        });
        assert_write_refused(inject(&mut plan, &store), "target");
    }

    /// `alice` in the shared fixture has user id 42, so this row satisfies
    /// `owner_id = $auth.id` and that one does not.
    fn body(owner_id: &str) -> Vec<u8> {
        nodedb_types::json_to_msgpack_or_empty(&serde_json::json!({
            "owner_id": owner_id,
            "amount": 100,
        }))
    }

    fn point_insert(collection: &str, owner_id: &str) -> PhysicalPlan {
        PhysicalPlan::Document(DocumentOp::PointInsert {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                collection,
            ),
            document_id: "d1".into(),
            value: body(owner_id),
            if_absent: false,
            surrogate: nodedb_types::Surrogate::new(1),
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            valid_time: Default::default(),
        })
    }

    fn point_update(collection: &str) -> PhysicalPlan {
        PhysicalPlan::Document(DocumentOp::PointUpdate {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                collection,
            ),
            document_id: "d1".into(),
            surrogate: None,
            pk_bytes: Vec::new(),
            updates: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
            valid_time: Default::default(),
        })
    }

    /// The compiled write predicate travels to the materialized-row gate.
    fn write_check(plan: &PhysicalPlan) -> &nodedb_types::RlsWriteCheck {
        plan.sole_rls_write_check().expect("document write check")
    }

    #[test]
    fn insert_carries_policy_without_judging_submitted_fields() {
        let store = store_with_write_policy("orders");
        for value in [body("42"), body("99"), vec![0x80]] {
            let mut plan = point_insert("orders", "42");
            let PhysicalPlan::Document(DocumentOp::PointInsert {
                value: submitted, ..
            }) = &mut plan
            else {
                panic!("point insert fixture");
            };
            *submitted = value.clone();
            inject(&mut plan, &store).expect("compile authenticated policy");
            assert!(write_check(&plan).has_predicate());
            let PhysicalPlan::Document(DocumentOp::PointInsert {
                value: submitted, ..
            }) = plan
            else {
                panic!("point insert fixture");
            };
            assert_eq!(submitted, value, "materialization owns the row image");
        }
    }

    #[test]
    fn point_put_carries_authenticated_policy_and_replaces_untrusted_verdict() {
        let store = store_with_write_policy("orders");
        let mut plan = PhysicalPlan::Document(DocumentOp::PointPut {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "orders",
            ),
            document_id: "d1".into(),
            value: vec![0x80],
            surrogate: nodedb_types::Surrogate::new(1),
            pk_bytes: b"d1".to_vec(),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: Vec::new(),
            valid_time: Default::default(),
            expected_version: None,
        });
        inject(&mut plan, &store).expect("compile authenticated policy");
        assert!(
            write_check(&plan).has_predicate(),
            "caller verdict cannot bypass policy"
        );
    }

    #[test]
    fn batch_insert_carries_policy_for_every_materialized_row() {
        let store = store_with_write_policy("orders");
        let documents = vec![("d1".into(), body("42")), ("d2".into(), body("99"))];
        let mut plan = PhysicalPlan::Document(DocumentOp::BatchInsert {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "orders",
            ),
            documents: documents.clone(),
            if_absent: false,
            surrogates: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            valid_times: vec![Default::default(); 2],
        });
        inject(&mut plan, &store).expect("compile authenticated policy");
        assert!(write_check(&plan).has_predicate());
        let PhysicalPlan::Document(DocumentOp::BatchInsert {
            documents: submitted,
            ..
        }) = plan
        else {
            panic!("batch insert fixture");
        };
        assert_eq!(submitted, documents);
    }

    /// An unresolvable `$auth.*` reference in a write predicate denies the
    /// write rather than admitting it.
    #[test]
    fn insert_fails_closed_on_an_unresolvable_auth_reference() {
        let store = store_with_predicate(
            "orders",
            PolicyType::Write,
            RlsPredicate::Compare {
                field: "owner_id".into(),
                op: CompareOp::Eq,
                value: PredicateValue::AuthRef("nonexistent_field".into()),
            },
        );
        let mut plan = point_insert("orders", "42");
        assert!(matches!(
            inject(&mut plan, &store),
            Err(crate::Error::RejectedAuthz { .. })
        ));
    }

    /// The post-image of an update exists only after the stored row is read, so
    /// the compiled predicate rides along for the handler to test it against.
    #[test]
    fn point_update_carries_the_write_predicate() {
        let store = store_with_write_policy("orders");
        let mut plan = point_update("orders");
        assert!(inject(&mut plan, &store).is_ok());
        assert!(
            write_check(&plan).has_predicate(),
            "write policy must reach the Data-Plane gate"
        );
    }

    /// A delete is gated the same way: the row it removes is only known after
    /// the handler reads it, so the predicate travels with the plan.
    #[test]
    fn bulk_delete_carries_the_write_predicate() {
        let store = store_with_write_policy("orders");
        let mut plan = PhysicalPlan::Document(DocumentOp::BulkDelete {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "orders",
            ),
            filters: Vec::new(),
            returning: None,
            ollp_predicted_surrogates: None,
            ollp_predicted_edges: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
            system_time: nodedb_types::SystemTimeScope::Current,
            limit: None,
        });
        assert!(inject(&mut plan, &store).is_ok());
        assert!(write_check(&plan).has_predicate());
    }

    /// Every MERGE arm writes a row resolved against the target, so the
    /// target's write policy is the one that reaches the gate.
    #[test]
    fn merge_carries_the_target_write_predicate() {
        let store = store_with_write_policy("target");
        let mut plan = PhysicalPlan::Document(DocumentOp::Merge {
            target_collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "target",
            ),
            source: page_source("source"),
            source_alias: "s".into(),
            target_join_col: "id".into(),
            source_join_col: "id".into(),
            clauses: Vec::new(),
            returning: None,
            resolved_inserts: None,
            resolved_insert_identities: Vec::new(),
            source_rows: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
            target_system_time: nodedb_types::SystemTimeScope::Current,
        });
        assert!(inject(&mut plan, &store).is_ok());
        assert!(write_check(&plan).has_predicate());
    }

    /// An upsert's conflict branch persists a merge with the stored row, so its
    /// gate is the same shipped predicate rather than a plan-time admission.
    #[test]
    fn upsert_carries_the_write_predicate() {
        let store = store_with_write_policy("orders");
        let mut plan = PhysicalPlan::Document(DocumentOp::Upsert {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "orders",
            ),
            document_id: "d1".into(),
            value: body("42"),
            on_conflict_updates: Vec::new(),
            surrogate: nodedb_types::Surrogate::new(1),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            valid_time: None,
            on_conflict_valid_time: Default::default(),
        });
        assert!(inject(&mut plan, &store).is_ok());
        assert!(write_check(&plan).has_predicate());
    }

    /// A `RETURNING` on an insert ships rows back, so a read-only policy must
    /// land in the insert's post-filter slot. Leaving it empty will return
    /// rows the same principal's `SELECT` hides.
    #[test]
    fn insert_receives_the_read_policy_filter() {
        let store = store_with_read_policy("orders");
        let mut plan = point_insert("orders", "42");
        assert!(inject(&mut plan, &store).is_ok());
        match &plan {
            PhysicalPlan::Document(DocumentOp::PointInsert { rls_filters, .. }) => assert!(
                !rls_filters.is_empty(),
                "the read policy must gate RETURNING output"
            ),
            other => panic!("plan shape changed: {other:?}"),
        }
    }

    /// An unresolvable `$auth.*` in a write predicate denies the statement
    /// instead of compiling to an empty (allow-everything) gate.
    #[test]
    fn a_gated_write_fails_closed_on_an_unresolvable_auth_reference() {
        let store = store_with_predicate(
            "orders",
            PolicyType::Write,
            RlsPredicate::Compare {
                field: "owner_id".into(),
                op: CompareOp::Eq,
                value: PredicateValue::AuthRef("nonexistent_field".into()),
            },
        );
        let mut plan = point_update("orders");
        assert!(matches!(
            inject(&mut plan, &store),
            Err(crate::Error::RejectedAuthz { .. })
        ));
    }

    /// A truncate removes every row without reading one, so there is no image
    /// the policy can decide.
    #[test]
    fn truncate_is_refused_under_a_write_policy() {
        let store = store_with_write_policy("orders");
        let mut plan = PhysicalPlan::Document(DocumentOp::Truncate {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "orders",
            ),
            restart_identity: false,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
        });
        assert_write_refused(inject(&mut plan, &store), "orders");
    }

    /// A `FOR ALL` policy decides both halves: the read filter lands in the
    /// post-fetch slot and the write predicate lands in the gate slot, as two
    /// separate fields.
    #[test]
    fn a_for_all_policy_gates_the_read_slot_and_the_write() {
        let store = store_with_predicate(
            "orders",
            PolicyType::All,
            RlsPredicate::Compare {
                field: "owner_id".into(),
                op: CompareOp::Eq,
                value: PredicateValue::AuthRef("id".into()),
            },
        );
        let mut plan = point_update("orders");
        assert!(inject(&mut plan, &store).is_ok());
        match &plan {
            PhysicalPlan::Document(DocumentOp::PointUpdate {
                rls_filters,
                rls_write_check,
                ..
            }) => {
                assert!(!rls_filters.is_empty(), "read half must gate RETURNING");
                assert!(
                    rls_write_check.has_predicate(),
                    "write half must gate the write"
                );
            }
            other => panic!("plan shape changed: {other:?}"),
        }

        let mut conforming = point_insert("orders", "42");
        assert!(inject(&mut conforming, &store).is_ok());
        let mut violating = point_insert("orders", "99");
        inject(&mut violating, &store).expect("ship policy for materialized image");
        assert!(write_check(&violating).has_predicate());
    }

    /// A read policy alone leaves the write gate empty — the write half is
    /// keyed on write policies only, so a `FOR SELECT` policy must not silently
    /// start rejecting writes.
    #[test]
    fn a_read_policy_alone_does_not_gate_writes() {
        let store = store_with_read_policy("orders");
        let mut insert = point_insert("orders", "99");
        assert!(inject(&mut insert, &store).is_ok());

        let mut update = point_update("orders");
        assert!(inject(&mut update, &store).is_ok());
        assert!(!write_check(&update).has_predicate());
    }

    /// With no policy at all every write shape runs untouched.
    #[test]
    fn writes_without_a_policy_record_that_injection_ran() {
        let mut insert = point_insert("orders", "99");
        let insert_before = insert.clone();
        assert!(inject_without_policy(&mut insert).is_ok());
        assert_eq!(
            write_check(&insert),
            &nodedb_types::RlsWriteCheck::NoPolicyApplies
        );
        let mut normalized_insert = insert.clone();
        super::super::plan::test_support::reset_write_check(&mut normalized_insert);
        assert_eq!(normalized_insert, insert_before);

        let mut update = point_update("orders");
        let update_before = update.clone();
        assert!(inject_without_policy(&mut update).is_ok());
        assert_eq!(
            write_check(&update),
            &nodedb_types::RlsWriteCheck::NoPolicyApplies
        );

        let mut normalized = update.clone();
        super::super::plan::test_support::reset_write_check(&mut normalized);
        assert_eq!(normalized, update_before, "nothing else may change");
    }

    fn indexed_fetch(collection: &str) -> PhysicalPlan {
        PhysicalPlan::Document(DocumentOp::IndexedFetch {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                collection,
            ),
            path: "$.email".into(),
            value: "a@b.c".into(),
            also: Vec::new(),
            filters: Vec::new(),
            rls_filters: Vec::new(),
            projection: Vec::new(),
            limit: 0,
            offset: 0,
            sort_keys: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
        })
    }

    /// The indexed fetch applies `rls_filters` before `filters` to every
    /// fetched body, so the policy lands in `rls_filters` rather than
    /// mixing with user predicates or refusing the plan.
    #[test]
    fn indexed_fetch_receives_the_policy_filter() {
        let store = store_with_read_policy("users");
        let mut plan = indexed_fetch("users");
        assert!(inject(&mut plan, &store).is_ok());
        match &plan {
            PhysicalPlan::Document(DocumentOp::IndexedFetch { rls_filters, .. }) => {
                assert!(!rls_filters.is_empty(), "policy filter must be injected")
            }
            other => panic!("plan shape changed: {other:?}"),
        }
    }

    /// With no policy the same fetch is untouched.
    #[test]
    fn indexed_fetch_without_a_policy_is_untouched() {
        let mut plan = indexed_fetch("users");
        let before = plan.clone();
        assert!(inject_without_policy(&mut plan).is_ok());
        assert_eq!(plan, before);
    }

    /// A `RETURNING` write ships rows back, so the policy lands in its
    /// post-filter slot — leaving the statement's own write predicate alone.
    #[test]
    fn bulk_update_receives_the_policy_filter() {
        let store = store_with_read_policy("users");
        let mut plan = PhysicalPlan::Document(DocumentOp::BulkUpdate {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "users",
            ),
            filters: Vec::new(),
            updates: Vec::new(),
            returning: None,
            ollp_predicted_surrogates: None,
            ollp_predicted_edges: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
            system_time: nodedb_types::SystemTimeScope::Current,
            valid_time: Default::default(),
        });
        assert!(inject(&mut plan, &store).is_ok());
        match &plan {
            PhysicalPlan::Document(DocumentOp::BulkUpdate {
                filters,
                rls_filters,
                ..
            }) => {
                assert!(
                    !rls_filters.is_empty(),
                    "policy must land in the post-filter slot"
                );
                assert!(
                    filters.is_empty(),
                    "the statement's own write predicate must stay untouched"
                );
            }
            other => panic!("plan shape changed: {other:?}"),
        }
    }

    /// Every row a MERGE returns belongs to the target, so the target's policy
    /// is the one injected — a policy on the source gates nothing here.
    #[test]
    fn merge_receives_the_target_collection_policy() {
        let store = store_with_read_policy("target");
        let mut plan = PhysicalPlan::Document(DocumentOp::Merge {
            target_collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "target",
            ),
            source: page_source("source"),
            source_alias: "s".into(),
            target_join_col: "id".into(),
            source_join_col: "id".into(),
            clauses: Vec::new(),
            returning: None,
            resolved_inserts: None,
            resolved_insert_identities: Vec::new(),
            source_rows: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
            target_system_time: nodedb_types::SystemTimeScope::Current,
        });
        assert!(inject(&mut plan, &store).is_ok());
        match &plan {
            PhysicalPlan::Document(DocumentOp::Merge { rls_filters, .. }) => {
                assert!(!rls_filters.is_empty(), "target policy must be injected")
            }
            other => panic!("plan shape changed: {other:?}"),
        }
    }

    /// A cardinality estimate counts rows the policy hides.
    #[test]
    fn estimate_count_is_refused_under_a_read_policy() {
        let store = store_with_read_policy("users");
        let mut plan = PhysicalPlan::Document(DocumentOp::EstimateCount {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "users",
            ),
            field: "id".into(),
        });
        assert_refused(inject(&mut plan, &store), "users");
    }
}
