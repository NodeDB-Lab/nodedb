// SPDX-License-Identifier: BUSL-1.1

//! Permission-tree resolution for vector-engine operations.

use nodedb_physical::physical_plan::{VectorOp, VectorResolvedMutation, VectorWriteTargets};

use super::context::{PermCtx, PermTreeLevel};
use super::plan::walk;

/// Exhaustive over [`VectorOp`] so a new vector operation forces a decision
/// between filtering, refusing, and no-op.
pub(super) fn apply_vector(ctx: &PermCtx<'_>, op: &mut VectorOp) -> crate::Result<()> {
    match op {
        // Filter, then recurse: the subtree lands in the post-candidate slot
        // the handler applies after HNSW returns candidates, and the prefilter
        // sub-plan is a full plan in its own right whose rows must be resolved
        // too.
        VectorOp::Search {
            collection,
            rls_filters,
            inline_prefilter_plan,
            ..
        } => {
            ctx.filter_into(collection, PermTreeLevel::Read, rls_filters)?;
            match inline_prefilter_plan {
                Some(child) => walk(ctx, child),
                None => Ok(()),
            }
        }

        // Filter: the fused per-field results are filtered post-candidate.
        VectorOp::MultiSearch {
            collection,
            rls_filters,
            ..
        } => ctx.filter_into(collection, PermTreeLevel::Read, rls_filters),

        // Filter: the subtree lands in `rls_filters`, separate from `filters`.
        VectorOp::SparseSearch {
            collection,
            rls_filters,
            ..
        } => ctx.filter_into(collection, PermTreeLevel::Read, rls_filters),

        // Refuse: the search returns scored document identities with no
        // filter slot, so rows outside the caller's subtree will be ranked.
        VectorOp::MultiVectorScoreSearch { collection, .. } => ctx.refuse_if_tree(
            collection,
            "the search returns scored document identities through a response shape that carries \
             no subtree filter",
        ),

        // Refuse: index statistics count every indexed row, including the ones
        // outside the subtree, and a statistics payload carries no resource
        // column to filter on.
        VectorOp::QueryStats { collection, .. } => ctx.refuse_if_tree(
            collection,
            "index statistics are counts over every indexed row, which the subtree filter cannot \
             be evaluated against",
        ),

        // Index-overlay writes carry no full row body; authorize write level.
        VectorOp::Insert { collection, .. }
        | VectorOp::BatchInsert { collection, .. }
        | VectorOp::SparseInsert { collection, .. }
        | VectorOp::MultiVectorInsert { collection, .. } => {
            ctx.authorize(collection, PermTreeLevel::Write)
        }

        // Vector-primary point inserts carry no `rls_write_check`; verify payload image directly.
        VectorOp::DirectInsert {
            collection,
            pk_bytes,
            payload,
            ..
        }
        | VectorOp::DirectInsertIfAbsent {
            collection,
            pk_bytes,
            payload,
            ..
        } => ctx.admit_write_value_map_image(
            collection,
            PermTreeLevel::Write,
            Some(pk_bytes),
            payload,
        ),

        // Upsert validates the proposed payload and injects the subtree check for
        // existing/conflict rows on the Data Plane.
        VectorOp::DirectUpsert {
            collection,
            pk_bytes,
            payload,
            rls_write_check,
            ..
        } => {
            ctx.admit_write_value_map_image(
                collection,
                PermTreeLevel::Write,
                Some(pk_bytes),
                payload,
            )?;
            ctx.merge_write_check(collection, PermTreeLevel::Write, rls_write_check)
        }

        VectorOp::DirectBatchWrite {
            collection,
            rows,
            rls_write_check,
            ..
        } => {
            for row in rows.iter() {
                ctx.admit_write_value_map_image(
                    collection,
                    PermTreeLevel::Write,
                    Some(&row.pk_bytes),
                    &row.payload,
                )?;
            }
            ctx.merge_write_check(collection, PermTreeLevel::Write, rls_write_check)
        }

        VectorOp::DirectUpdate {
            collection,
            targets,
            rls_write_check,
            ..
        } => {
            ctx.merge_write_check(collection, PermTreeLevel::Write, rls_write_check)?;
            if let VectorWriteTargets::Predicate(filters) = targets {
                ctx.filter_into(collection, PermTreeLevel::Write, filters)?;
            }
            Ok(())
        }

        VectorOp::DirectDelete {
            collection,
            targets,
            rls_write_check,
            ..
        } => {
            ctx.merge_write_check(collection, PermTreeLevel::Delete, rls_write_check)?;
            if let VectorWriteTargets::Predicate(filters) = targets {
                ctx.filter_into(collection, PermTreeLevel::Delete, filters)?;
            }
            Ok(())
        }

        VectorOp::DirectTruncate { collection, .. } => ctx.refuse_if_tree(
            collection,
            "a truncate removes every row without reading one, so no row is checked against the subtree",
        ),

        // Index-overlay deletions remove only the index entry for a companion document write.
        VectorOp::Delete { collection, .. }
        | VectorOp::DeleteBySurrogate { collection, .. }
        | VectorOp::SparseDelete { collection, .. }
        | VectorOp::MultiVectorDelete { collection, .. } => {
            ctx.authorize(collection, PermTreeLevel::Delete)
        }

        // Recurse: the wrapped op is the intercepted write verbatim.
        VectorOp::ResolveDirectWrite(inner) => apply_vector(ctx, inner),

        VectorOp::ResolvedDirectWrite {
            collection,
            mutations,
            rls_write_check,
            ..
        } => {
            for mutation in mutations.iter() {
                match mutation {
                    VectorResolvedMutation::Delete { old_payload, .. } => {
                        ctx.admit_write_value_map_image(
                            collection,
                            PermTreeLevel::Delete,
                            None,
                            old_payload,
                        )?;
                    }
                    VectorResolvedMutation::Update {
                        old_payload,
                        merged_payload,
                        ..
                    } => {
                        ctx.admit_write_value_map_image(
                            collection,
                            PermTreeLevel::Write,
                            None,
                            old_payload,
                        )?;
                        ctx.admit_write_value_map_image(
                            collection,
                            PermTreeLevel::Write,
                            None,
                            merged_payload,
                        )?;
                    }
                    VectorResolvedMutation::Upsert {
                        pk_bytes,
                        payload,
                        old_payload,
                        ..
                    } => {
                        if let Some(old) = old_payload.as_deref() {
                            ctx.admit_write_value_map_image(
                                collection,
                                PermTreeLevel::Write,
                                Some(pk_bytes),
                                old,
                            )?;
                        }
                        ctx.admit_write_value_map_image(
                            collection,
                            PermTreeLevel::Write,
                            Some(pk_bytes),
                            payload,
                        )?;
                    }
                }
            }
            let coll_ref: &nodedb_types::QualifiedCollection = collection;
            ctx.merge_resolved_write_check(
                mutations.iter().map(|mutation| {
                    let level = match mutation {
                        VectorResolvedMutation::Update { .. }
                        | VectorResolvedMutation::Upsert { .. } => PermTreeLevel::Write,
                        VectorResolvedMutation::Delete { .. } => PermTreeLevel::Delete,
                    };
                    (coll_ref, level)
                }),
                rls_write_check,
            )
        }

        // No-op: index configuration and index maintenance. They act on the
        // index structure rather than on rows, and are authorized as DDL.
        VectorOp::SetParams { .. }
        | VectorOp::DropIndex { .. }
        | VectorOp::Seal { .. }
        | VectorOp::CompactIndex { .. }
        | VectorOp::Rebuild { .. } => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::{DocumentOp, VectorOp};

    use super::super::plan::test_support::{
        apply, assert_refused, cache_with_tree, injected_resources, readable, sorted,
    };
    use crate::bridge::envelope::PhysicalPlan;

    fn search_with_prefilter(collection: &str, prefilter: Option<PhysicalPlan>) -> PhysicalPlan {
        PhysicalPlan::Vector(VectorOp::Search {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                collection,
            ),
            query_vector: vec![0.1, 0.2],
            top_k: Some(4),
            ef_search: 0,
            metric: Some(nodedb_types::vector_distance::DistanceMetric::L2),
            filter_bitmap: None,
            field_name: String::new(),
            rls_filters: Vec::new(),
            filters: Vec::new(),
            inline_prefilter_plan: prefilter.map(Box::new),
            ann_options: Default::default(),
            skip_payload_fetch: false,
            payload_filters: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
        })
    }

    /// A vector search over a governed collection was previously unlisted and
    /// returned neighbours from the whole collection. It is now narrowed to
    /// the readable subtree.
    #[test]
    fn search_is_narrowed_to_the_readable_subtree() {
        let cache = cache_with_tree("embeddings");
        let mut plan = search_with_prefilter("embeddings", None);
        assert!(apply(&mut plan, &cache).is_ok());
        match &plan {
            PhysicalPlan::Vector(VectorOp::Search { rls_filters, .. }) => {
                assert_eq!(sorted(injected_resources(rls_filters)), readable());
            }
            other => panic!("plan shape changed: {other:?}"),
        }
    }

    /// The prefilter sub-plan is a real read of its own collection, so a
    /// refusable op nested there is still caught.
    #[test]
    fn inline_prefilter_plan_is_walked() {
        let cache = cache_with_tree("users");
        let mut plan = search_with_prefilter(
            "embeddings",
            Some(PhysicalPlan::Document(DocumentOp::IndexLookup {
                collection: nodedb_types::QualifiedCollection::new(
                    nodedb_types::DatabaseId::DEFAULT,
                    "users",
                ),
                path: "$.email".into(),
                value: "a@b.c".into(),
                system_time: nodedb_types::SystemTimeScope::Current,
            })),
        );
        assert_refused(apply(&mut plan, &cache), "users");
    }

    /// A sparse search over a governed collection is narrowed to the
    /// readable subtree through its filter.
    #[test]
    fn sparse_search_is_narrowed_to_the_readable_subtree() {
        let cache = cache_with_tree("docs");
        let mut plan = PhysicalPlan::Vector(VectorOp::SparseSearch {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "docs",
            ),
            field_name: "sparse".into(),
            query_entries: vec![(1, 1.0)],
            top_k: 5,
            filters: Vec::new(),
            rls_filters: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
        });
        assert!(apply(&mut plan, &cache).is_ok());
        match &plan {
            PhysicalPlan::Vector(VectorOp::SparseSearch {
                rls_filters,
                filters,
                ..
            }) => {
                assert!(filters.is_empty(), "user filters must remain untouched");
                assert_eq!(sorted(injected_resources(rls_filters)), readable());
            }
            other => panic!("plan shape changed: {other:?}"),
        }
    }

    fn value_map_bytes(doc_id: &str) -> Vec<u8> {
        let map = std::collections::HashMap::from([(
            "doc_id".to_string(),
            nodedb_types::Value::String(doc_id.to_owned()),
        )]);
        zerompk::to_msgpack_vec(&map).expect("encode payload")
    }

    fn write_predicate_bytes(check: &nodedb_types::RlsWriteCheck) -> &[u8] {
        match check {
            nodedb_types::RlsWriteCheck::Predicate(bytes) => bytes.as_slice(),
            other => panic!("expected Predicate check, got {other:?}"),
        }
    }

    #[test]
    fn vector_primary_writes_check_resource_column_and_truncate_refuses() {
        use nodedb_physical::physical_plan::{VectorResolvedMutation, VectorWriteTargets};

        use super::super::plan::test_support::{apply_as, superuser_auth};

        let cache = cache_with_tree("embeddings");
        let coll =
            nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "embeddings");

        let mut bad_insert = PhysicalPlan::Vector(VectorOp::DirectInsert {
            collection: coll.clone(),
            field: "emb".into(),
            surrogate: nodedb_types::Surrogate::new(1),
            pk_bytes: b"k1".to_vec(),
            vector: vec![0.1, 0.2],
            payload: value_map_bytes("doc_c"),
            quantization: Default::default(),
            storage_dtype: Default::default(),
            payload_indexes: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
        });
        assert!(matches!(
            apply(&mut bad_insert, &cache),
            Err(crate::Error::RejectedAuthz { .. })
        ));

        let mut good_upsert = PhysicalPlan::Vector(VectorOp::DirectUpsert {
            collection: coll.clone(),
            field: "emb".into(),
            surrogate: nodedb_types::Surrogate::new(1),
            pk_bytes: b"k1".to_vec(),
            vector: vec![0.1, 0.2],
            payload: value_map_bytes("doc_a"),
            quantization: Default::default(),
            storage_dtype: Default::default(),
            payload_indexes: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
            on_conflict_updates: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        });
        assert!(apply(&mut good_upsert, &cache).is_ok());
        match &good_upsert {
            PhysicalPlan::Vector(VectorOp::DirectUpsert {
                rls_write_check, ..
            }) => {
                assert_eq!(
                    sorted(injected_resources(write_predicate_bytes(rls_write_check))),
                    vec!["doc_a".to_owned()]
                );
            }
            other => panic!("unexpected plan: {other:?}"),
        }

        let mut bad_resolved_del = PhysicalPlan::Vector(VectorOp::ResolvedDirectWrite {
            collection: coll.clone(),
            field: "emb".into(),
            quantization: Default::default(),
            storage_dtype: Default::default(),
            payload_indexes: Vec::new(),
            mutations: vec![VectorResolvedMutation::Delete {
                surrogate: nodedb_types::Surrogate::new(1),
                old_payload: value_map_bytes("doc_c"),
            }],
            response_payload: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
        });
        assert!(matches!(
            apply(&mut bad_resolved_del, &cache),
            Err(crate::Error::RejectedAuthz { .. })
        ));

        let mut direct_del = PhysicalPlan::Vector(VectorOp::DirectDelete {
            collection: coll.clone(),
            field: "emb".into(),
            targets: VectorWriteTargets::Predicate(Vec::new()),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        });
        assert!(apply(&mut direct_del, &cache).is_ok());
        match &direct_del {
            PhysicalPlan::Vector(VectorOp::DirectDelete {
                targets: VectorWriteTargets::Predicate(filters),
                rls_write_check,
                ..
            }) => {
                assert_eq!(
                    sorted(injected_resources(filters)),
                    vec!["doc_a".to_owned()]
                );
                assert_eq!(
                    sorted(injected_resources(write_predicate_bytes(rls_write_check))),
                    vec!["doc_a".to_owned()]
                );
            }
            other => panic!("unexpected plan: {other:?}"),
        }

        let mut trunc = PhysicalPlan::Vector(VectorOp::DirectTruncate {
            collection: coll,
            field: "emb".into(),
            restart_identity: false,
        });
        assert_refused(apply(&mut trunc, &cache), "embeddings");
        assert!(apply_as(&mut trunc, &cache, &superuser_auth()).is_ok());
    }
}
