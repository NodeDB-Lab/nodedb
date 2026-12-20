// SPDX-License-Identifier: BUSL-1.1

//! Permission-tree resolution for document-engine operations.

use nodedb_physical::physical_plan::document::MergeActionOp;
use nodedb_physical::physical_plan::{DocumentOp, DocumentResolvedMutation, RowSource};

use super::context::{PermCtx, PermTreeLevel};

/// Exhaustive over [`DocumentOp`] so a new document operation forces a
/// decision between filtering, refusing, and no-op.
pub(super) fn apply_document(ctx: &PermCtx<'_>, op: &mut DocumentOp) -> crate::Result<()> {
    match op {
        // Filter: subtree filters land in `rls_filters` and run fail-closed
        // before user WHERE predicates.
        DocumentOp::Scan {
            collection,
            rls_filters,
            ..
        } => ctx.filter_into(collection, PermTreeLevel::Read, rls_filters),

        // Filter: fetched bodies run `rls_filters` fail-closed before `filters`.
        DocumentOp::IndexedFetch {
            collection,
            rls_filters,
            ..
        } => ctx.filter_into(collection, PermTreeLevel::Read, rls_filters),

        // Filter: no pushdown slot, so the handler evaluates post-fetch.
        // A row outside the subtree reads back as absent.
        DocumentOp::PointGet {
            collection,
            rls_filters,
            ..
        }
        | DocumentOp::RangeScan {
            collection,
            rls_filters,
            ..
        } => ctx.filter_into(collection, PermTreeLevel::Read, rls_filters),

        // Refuse: returns index entries rather than rows, so there is no
        // resource column to evaluate the subtree filter against.
        DocumentOp::IndexLookup { collection, .. } => ctx.refuse_if_tree(
            collection,
            "the lookup returns index entries, not row bodies, so the subtree filter has nothing \
             to evaluate against",
        ),

        // Refuse: a scalar count spans the whole collection, no column to
        // filter on.
        DocumentOp::EstimateCount { collection, .. } => ctx.refuse_if_tree(
            collection,
            "the estimate is a row count, which the subtree filter cannot be evaluated against",
        ),

        // Refuse: streams raw triples with no filter slot — every body
        // will copy regardless of the tree.
        DocumentOp::MaterializeScan { collection, .. } => ctx.refuse_if_tree(
            collection,
            "the materializing scan streams raw stored bodies through a cursor payload that \
             carries no subtree filter",
        ),

        // Per-row write gate: `resource_column IN accessible` lands in
        // `rls_write_check` so Data Plane evaluates every written row image.
        DocumentOp::PointPut {
            collection,
            rls_write_check,
            ..
        }
        | DocumentOp::PointInsert {
            collection,
            rls_write_check,
            ..
        }
        | DocumentOp::PointUpdate {
            collection,
            rls_write_check,
            ..
        }
        | DocumentOp::BatchInsert {
            collection,
            rls_write_check,
            ..
        }
        | DocumentOp::Upsert {
            collection,
            rls_write_check,
            ..
        }
        | DocumentOp::BatchUpsert {
            collection,
            rls_write_check,
            ..
        } => ctx.merge_write_check(collection, PermTreeLevel::Write, rls_write_check),

        // Balance delta carries only target surrogate + decimal amount; keep
        // write-level collection authorization.
        DocumentOp::ApplyBalanceDelta { collection, .. } => {
            ctx.authorize(collection, PermTreeLevel::Write)
        }

        // Write level: `filters` narrows existing rows to the write subtree,
        // and `rls_write_check` guards post-images against changing `resource_column`.
        DocumentOp::BulkUpdate {
            collection,
            filters,
            rls_write_check,
            ..
        } => {
            ctx.merge_write_check(collection, PermTreeLevel::Write, rls_write_check)?;
            ctx.filter_into(collection, PermTreeLevel::Write, filters)
        }

        // Keyed delete evaluates the stored pre-image against `rls_write_check`.
        DocumentOp::PointDelete {
            collection,
            rls_write_check,
            ..
        } => ctx.merge_write_check(collection, PermTreeLevel::Delete, rls_write_check),

        // Truncate removes every row without reading one, so refuse when a
        // permission tree governs the collection (superusers already bypass).
        DocumentOp::Truncate { collection, .. } => ctx.refuse_if_tree(
            collection,
            "a truncate removes every row without reading one, so no row is checked against the subtree",
        ),

        // Delete level: `filters` and `rls_write_check` both narrow to the delete subtree.
        DocumentOp::BulkDelete {
            collection,
            filters,
            rls_write_check,
            ..
        } => {
            ctx.merge_write_check(collection, PermTreeLevel::Delete, rls_write_check)?;
            ctx.filter_into(collection, PermTreeLevel::Delete, filters)
        }

        // Target carries no write-check slot and rows come from a deferred read.
        DocumentOp::InsertSelect {
            target_collection,
            source,
            ..
        } => {
            ctx.refuse_if_tree(
                target_collection,
                "the inserted rows are produced by a read resolved after planning, so no row is \
                 checked against the subtree",
            )?;
            apply_row_source(ctx, source)
        }

        // Target narrows via `target_filters` and validates post-images via `rls_write_check`.
        DocumentOp::UpdateFromJoin {
            target_collection,
            source,
            target_filters,
            rls_write_check,
            ..
        } => {
            apply_row_source(ctx, source)?;
            ctx.merge_write_check(target_collection, PermTreeLevel::Write, rls_write_check)?;
            ctx.filter_into(target_collection, PermTreeLevel::Write, target_filters)
        }

        // Enforce per-row target subtree via `rls_write_check` alongside reading source rows.
        DocumentOp::Merge {
            target_collection,
            source,
            clauses,
            rls_write_check,
            ..
        } => {
            apply_row_source(ctx, source)?;
            let has_delete = clauses
                .iter()
                .any(|clause| matches!(clause.action, MergeActionOp::Delete));
            let has_write = clauses
                .iter()
                .any(|clause| !matches!(clause.action, MergeActionOp::Delete))
                || clauses.is_empty();
            if has_delete && has_write {
                let write_set = ctx.accessible_set(target_collection, PermTreeLevel::Write)?;
                let delete_set = ctx.accessible_set(target_collection, PermTreeLevel::Delete)?;
                match (write_set, delete_set) {
                    (Some(w), Some(d)) if w == d => ctx.merge_write_check(
                        target_collection,
                        PermTreeLevel::Write,
                        rls_write_check,
                    ),
                    (None, None) => Ok(()),
                    _ => ctx.refuse_if_tree(
                        target_collection,
                        "a MERGE combining writes and deletes cannot enforce distinct write and \
                         delete subtrees in one check",
                    ),
                }
            } else if has_delete {
                ctx.merge_write_check(target_collection, PermTreeLevel::Delete, rls_write_check)
            } else {
                ctx.merge_write_check(target_collection, PermTreeLevel::Write, rls_write_check)
            }
        }

        // Recurse: the wrapped op is the intercepted write verbatim.
        DocumentOp::ResolveWrite(inner) => apply_document(ctx, inner),

        // Enforce per-mutation subtree membership on each put body and across
        // the shared `rls_write_check`.
        DocumentOp::ResolvedWrite {
            mutations,
            rls_write_check,
            ..
        } => {
            for mutation in mutations.iter() {
                if let DocumentResolvedMutation::Put {
                    collection,
                    document_id,
                    value,
                    ..
                } = mutation
                {
                    ctx.admit_write_msgpack_image(
                        collection,
                        PermTreeLevel::Write,
                        Some(document_id.as_bytes()),
                        value,
                    )?;
                }
            }
            ctx.merge_resolved_write_check(
                mutations.iter().map(|m| {
                    let level = match m {
                        DocumentResolvedMutation::Put { .. } => PermTreeLevel::Write,
                        DocumentResolvedMutation::Delete { .. } => PermTreeLevel::Delete,
                    };
                    (m.collection(), level)
                }),
                rls_write_check,
            )
        }

        // No-op: DDL describes the collection, authorized separately.
        DocumentOp::Register { .. } | DocumentOp::RegisterBatch(_)
        | DocumentOp::DropIndex { .. }
        | DocumentOp::BackfillIndex { .. } => Ok(()),
    }
}

/// Narrow an orchestrated write's source to the readable subtree: a page
/// source through its filter slot, a query source through its whole plan.
fn apply_row_source(ctx: &PermCtx<'_>, source: &mut RowSource) -> crate::Result<()> {
    match source {
        RowSource::DocumentPages(page) => {
            ctx.filter_into(&page.collection, PermTreeLevel::Read, &mut page.rls_filters)
        }
        RowSource::Query(query) => super::plan::walk(ctx, &mut query.plan),
    }
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::DocumentOp;

    use super::super::plan::test_support::{
        apply, assert_refused, cache_with_tree, injected_resources, readable, sorted,
    };
    use crate::bridge::envelope::PhysicalPlan;

    /// A point get has no pushdown slot, so the subtree lands in the
    /// post-fetch slot the handler evaluates.
    #[test]
    fn point_get_receives_the_subtree_filter() {
        let cache = cache_with_tree("docs");
        let mut plan = PhysicalPlan::Document(DocumentOp::PointGet {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "docs",
            ),
            document_id: "d1".into(),
            surrogate: None,
            pk_bytes: Vec::new(),
            rls_filters: Vec::new(),
            system_time: Default::default(),
            valid_at_ms: None,
            include_version: false,
        });
        assert!(apply(&mut plan, &cache).is_ok());
        match &plan {
            PhysicalPlan::Document(DocumentOp::PointGet { rls_filters, .. }) => {
                assert_eq!(sorted(injected_resources(rls_filters)), readable());
            }
            other => panic!("plan shape changed: {other:?}"),
        }
    }

    /// A bulk delete narrows to the delete subtree, which is stricter than the
    /// readable one.
    #[test]
    fn bulk_delete_narrows_to_the_delete_subtree() {
        let cache = cache_with_tree("docs");
        let mut plan = PhysicalPlan::Document(DocumentOp::BulkDelete {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "docs",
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
        assert!(apply(&mut plan, &cache).is_ok());
        match &plan {
            PhysicalPlan::Document(DocumentOp::BulkDelete { filters, .. }) => {
                assert_eq!(
                    sorted(injected_resources(filters)),
                    vec!["doc_a".to_owned()]
                );
            }
            other => panic!("plan shape changed: {other:?}"),
        }
    }

    /// A MERGE source is narrowed to the readable subtree through its page
    /// filter slot, so no row outside the subtree reaches the target.
    #[test]
    fn merge_source_receives_the_subtree_filter() {
        let cache = cache_with_tree("docs");
        let mut plan = PhysicalPlan::Document(DocumentOp::Merge {
            target_collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "target",
            ),
            source: nodedb_physical::physical_plan::RowSource::whole_collection(
                nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "docs"),
            ),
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
        assert!(apply(&mut plan, &cache).is_ok());
        match &plan {
            PhysicalPlan::Document(DocumentOp::Merge {
                source: nodedb_physical::physical_plan::RowSource::DocumentPages(page),
                ..
            }) => {
                assert_eq!(sorted(injected_resources(&page.rls_filters)), readable());
            }
            other => panic!("plan shape changed: {other:?}"),
        }
    }

    /// An index lookup returns index entries with no resource column.
    #[test]
    fn index_lookup_is_refused_under_a_tree() {
        let cache = cache_with_tree("docs");
        let mut plan = PhysicalPlan::Document(DocumentOp::IndexLookup {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "docs",
            ),
            path: "$.email".into(),
            value: "a@b.c".into(),
            system_time: nodedb_types::SystemTimeScope::Current,
        });
        assert_refused(apply(&mut plan, &cache), "docs");
    }

    fn write_predicate_bytes(check: &nodedb_types::RlsWriteCheck) -> &[u8] {
        match check {
            nodedb_types::RlsWriteCheck::Predicate(bytes) => bytes.as_slice(),
            other => panic!("expected Predicate check, got {other:?}"),
        }
    }

    #[test]
    fn keyed_document_writes_and_deletes_inject_subtree_write_check() {
        let cache = cache_with_tree("docs");
        let coll =
            nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "docs");

        let mut put = PhysicalPlan::Document(DocumentOp::PointPut {
            collection: coll.clone(),
            document_id: "d1".into(),
            value: vec![],
            surrogate: nodedb_types::Surrogate::new(1),
            pk_bytes: b"d1".to_vec(),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            resolved_sum_targets: Vec::new(),
            valid_time: Default::default(),
            expected_version: None,
        });

        assert!(apply(&mut put, &cache).is_ok());
        match &put {
            PhysicalPlan::Document(DocumentOp::PointPut {
                rls_write_check, ..
            }) => {
                assert_eq!(
                    sorted(injected_resources(write_predicate_bytes(rls_write_check))),
                    vec!["doc_a".to_owned()]
                );
            }
            other => panic!("unexpected plan: {other:?}"),
        }

        let mut del = PhysicalPlan::Document(DocumentOp::PointDelete {
            collection: coll,
            document_id: "d1".into(),
            surrogate: Some(nodedb_types::Surrogate::new(1)),
            pk_bytes: b"d1".to_vec(),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            resolved_sum_targets: Vec::new(),
        });
        assert!(apply(&mut del, &cache).is_ok());
        match &del {
            PhysicalPlan::Document(DocumentOp::PointDelete {
                rls_write_check, ..
            }) => {
                assert_eq!(
                    sorted(injected_resources(write_predicate_bytes(rls_write_check))),
                    vec!["doc_a".to_owned()]
                );
            }
            other => panic!("unexpected plan: {other:?}"),
        }
    }

    #[test]
    fn document_truncate_refuses_under_tree_and_bypasses_for_superuser() {
        use super::super::plan::test_support::{apply_as, superuser_auth};

        let cache = cache_with_tree("docs");
        let coll =
            nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "docs");
        let mut plan = PhysicalPlan::Document(DocumentOp::Truncate {
            collection: coll,
            restart_identity: false,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
        });
        assert_refused(apply(&mut plan, &cache), "docs");
        assert!(apply_as(&mut plan, &cache, &superuser_auth()).is_ok());
    }

    #[test]
    fn document_resolved_write_checks_put_resource_column_and_sets_predicate() {
        use nodedb_physical::physical_plan::DocumentResolvedMutation;

        let cache = cache_with_tree("docs");
        let coll =
            nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "docs");
        let make_resolved = |doc_id_val: &str| {
            let body = nodedb_types::json_to_msgpack_or_empty(
                &serde_json::json!({ "doc_id": doc_id_val }),
            );
            PhysicalPlan::Document(DocumentOp::ResolvedWrite {
                mutations: vec![DocumentResolvedMutation::Put {
                    collection: coll.clone(),
                    document_id: "row1".into(),
                    surrogate: nodedb_types::Surrogate::new(1),
                    pk_bytes: b"row1".to_vec(),
                    value: body,
                    precondition: None,
                    resolved_sum_targets: Vec::new(),
                    valid_time: Default::default(),
                }],
                response_payload: Vec::new(),
                rls_write_check: nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
            })
        };

        let mut forbidden = make_resolved("doc_c");
        assert!(matches!(
            apply(&mut forbidden, &cache),
            Err(crate::Error::RejectedAuthz { .. })
        ));

        let mut allowed = make_resolved("doc_a");
        assert!(apply(&mut allowed, &cache).is_ok());
        match &allowed {
            PhysicalPlan::Document(DocumentOp::ResolvedWrite {
                rls_write_check, ..
            }) => {
                assert_eq!(
                    sorted(injected_resources(write_predicate_bytes(rls_write_check))),
                    vec!["doc_a".to_owned()]
                );
            }
            other => panic!("unexpected plan: {other:?}"),
        }
    }
}
