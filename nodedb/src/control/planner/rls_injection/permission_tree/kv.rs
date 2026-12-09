// SPDX-License-Identifier: BUSL-1.1

//! Permission-tree resolution for key-value engine operations.

use nodedb_physical::physical_plan::{KvBatchIntent, KvOp, KvResolvedMutation};

use super::context::{PermCtx, PermTreeLevel};

/// Exhaustive over [`KvOp`] so a new key-value operation forces a decision
/// between filtering, refusing, and no-op.
pub(super) fn apply_kv(ctx: &PermCtx<'_>, op: &mut KvOp) -> crate::Result<()> {
    match op {
        // Filter: subtree filters land in `rls_filters` and run fail-closed
        // before user WHERE predicates.
        KvOp::Scan {
            collection,
            rls_filters,
            ..
        } => ctx.filter_into(collection, PermTreeLevel::Read, rls_filters),

        // Filter: no pushdown slot, so the handler evaluates post-fetch.
        // A row outside the subtree reads back as absent.
        KvOp::Get {
            collection,
            rls_filters,
            ..
        }
        | KvOp::BatchGet {
            collection,
            rls_filters,
            ..
        }
        | KvOp::FieldGet {
            collection,
            rls_filters,
            ..
        } => ctx.filter_into(collection, PermTreeLevel::Read, rls_filters),

        // Refuse: no row body to filter, and answering discloses that a
        // hidden key exists.
        KvOp::GetTtl { collection, .. } => ctx.refuse_if_tree(
            collection,
            "the reply is a TTL rather than a row body, so the subtree filter cannot be evaluated \
             and the answer alone discloses that the key exists",
        ),

        // Refuse: the clone materializer streams raw `(key, value)` pairs
        // through a cursor payload with no filter slot.
        KvOp::MaterializeScan { collection, .. } => ctx.refuse_if_tree(
            collection,
            "the materializing scan streams raw stored values through a cursor payload that \
             carries no subtree filter",
        ),

        // Refuse: compares `expected` against the stored row and returns
        // `current_value` with no row-filter slot.
        KvOp::Cas { collection, .. } => ctx.refuse_if_tree(
            collection,
            "KV_CAS compares against and returns stored values without a row filter slot",
        ),

        // Inject read filter for `old_value` and write subtree check into `rls_write_check`.
        KvOp::GetSet {
            collection,
            rls_filters,
            rls_write_check,
            ..
        } => {
            ctx.filter_into(collection, PermTreeLevel::Read, rls_filters)?;
            ctx.merge_write_check(collection, PermTreeLevel::Write, rls_write_check)
        }

        // `InsertIfAbsent` carries no `rls_write_check` slot; check its incoming
        // image upfront against `resource_column IN accessible`.
        KvOp::InsertIfAbsent {
            collection,
            key,
            value,
            ..
        } => ctx.admit_write_msgpack_image(collection, PermTreeLevel::Write, Some(key), value),

        // Merge batches carry a separate merge check in addition to `rls_write_check`.
        KvOp::BatchPut {
            collection,
            intent:
                KvBatchIntent::Merge {
                    rls_write_check: merge_check,
                    ..
                },
            rls_write_check,
            ..
        } => {
            ctx.merge_write_check(collection, PermTreeLevel::Write, rls_write_check)?;
            ctx.merge_write_check(collection, PermTreeLevel::Write, merge_check)
        }

        // Write level per-row: merge `resource_column IN accessible` into `rls_write_check`.
        KvOp::Put {
            collection,
            rls_write_check,
            ..
        }
        | KvOp::Insert {
            collection,
            rls_write_check,
            ..
        }
        | KvOp::InsertOnConflictUpdate {
            collection,
            rls_write_check,
            ..
        }
        | KvOp::BatchPut {
            collection,
            rls_write_check,
            ..
        }
        | KvOp::FieldSet {
            collection,
            rls_write_check,
            ..
        }
        | KvOp::Expire {
            collection,
            rls_write_check,
            ..
        }
        | KvOp::Persist {
            collection,
            rls_write_check,
            ..
        }
        | KvOp::Incr {
            collection,
            rls_write_check,
            ..
        }
        | KvOp::IncrFloat {
            collection,
            rls_write_check,
            ..
        }
        | KvOp::Transfer {
            collection,
            rls_write_check,
            ..
        } => ctx.merge_write_check(collection, PermTreeLevel::Write, rls_write_check),

        // Predicate update narrows scan via `filters` and enforces post-image via `rls_write_check`.
        KvOp::PredicateUpdate {
            collection,
            filters,
            rls_write_check,
            ..
        } => {
            ctx.merge_write_check(collection, PermTreeLevel::Write, rls_write_check)?;
            ctx.filter_into(collection, PermTreeLevel::Write, filters)
        }

        // Delete checks pre-image against delete subtree via `rls_write_check`.
        KvOp::Delete {
            collection,
            rls_write_check,
            ..
        } => ctx.merge_write_check(collection, PermTreeLevel::Delete, rls_write_check),

        KvOp::PredicateDelete {
            collection,
            filters,
            rls_write_check,
            ..
        } => {
            ctx.merge_write_check(collection, PermTreeLevel::Delete, rls_write_check)?;
            ctx.filter_into(collection, PermTreeLevel::Delete, filters)
        }

        KvOp::Truncate { collection, .. } => ctx.refuse_if_tree(
            collection,
            "a truncate removes every row without reading one, so no row is checked against the subtree",
        ),

        // Delete on source, write on destination — each gets its own write check.
        KvOp::TransferItem {
            source_collection,
            dest_collection,
            source_rls_write_check,
            dest_rls_write_check,
            ..
        } => {
            ctx.merge_write_check(
                source_collection,
                PermTreeLevel::Delete,
                source_rls_write_check,
            )?;
            ctx.merge_write_check(dest_collection, PermTreeLevel::Write, dest_rls_write_check)
        }

        // Refuse: plan names only the index, not its owning collection.
        // Falls back to the tenant-wide question, as RLS does.
        KvOp::SortedIndexRank { .. }
        | KvOp::SortedIndexTopK { .. }
        | KvOp::SortedIndexRange { .. }
        | KvOp::SortedIndexCount { .. }
        | KvOp::SortedIndexScore { .. } => ctx.refuse_if_any_tree(
            "a sorted-index read returns ranked keys, a rank, or a count taken from stored rows, \
             and the plan names only the index",
        ),

        // Refuse: the reply is ranked keys, a rank, or a count, with no row
        // body to filter. The plan names the owning collection.
        KvOp::SortedIndexTxnRead { collection, .. } => ctx.refuse_if_tree(
            collection,
            "a sorted-index read returns ranked keys, a rank, or a count taken from stored rows, \
             so the subtree filter cannot be evaluated",
        ),

        // Resolve against the wrapped op: it is the intercepted write
        // verbatim, so it authorizes at exactly the level that write does.
        KvOp::ResolveWrite(inner) => apply_kv(ctx, inner),

        KvOp::ResolvedWrite {
            mutations,
            rls_write_check,
            ..
        } => {
            for mutation in mutations.iter() {
                match mutation {
                    KvResolvedMutation::Put {
                        collection,
                        key,
                        value,
                        precondition,
                        ..
                    } => {
                        if let Some(pre) = precondition.as_deref() {
                            ctx.admit_write_msgpack_image(
                                collection,
                                PermTreeLevel::Write,
                                Some(key),
                                pre,
                            )?;
                        }
                        ctx.admit_write_msgpack_image(
                            collection,
                            PermTreeLevel::Write,
                            Some(key),
                            value,
                        )?;
                    }
                    KvResolvedMutation::Rewrite {
                        collection,
                        key,
                        value,
                        precondition,
                        ..
                    } => {
                        ctx.admit_write_msgpack_image(
                            collection,
                            PermTreeLevel::Write,
                            Some(key),
                            precondition,
                        )?;
                        ctx.admit_write_msgpack_image(
                            collection,
                            PermTreeLevel::Write,
                            Some(key),
                            value,
                        )?;
                    }
                    KvResolvedMutation::Delete {
                        collection,
                        key,
                        precondition,
                    } => {
                        if let Some(pre) = precondition.as_deref() {
                            ctx.admit_write_msgpack_image(
                                collection,
                                PermTreeLevel::Delete,
                                Some(key),
                                pre,
                            )?;
                        } else {
                            ctx.authorize(collection, PermTreeLevel::Delete)?;
                        }
                    }
                    KvResolvedMutation::Expire {
                        collection,
                        key,
                        precondition,
                        ..
                    }
                    | KvResolvedMutation::Persist {
                        collection,
                        key,
                        precondition,
                    } => {
                        if let Some(pre) = precondition.as_deref() {
                            ctx.admit_write_msgpack_image(
                                collection,
                                PermTreeLevel::Write,
                                Some(key),
                                pre,
                            )?;
                        } else {
                            ctx.authorize(collection, PermTreeLevel::Write)?;
                        }
                    }
                    KvResolvedMutation::Reap { collection, .. } => {
                        ctx.authorize(collection, PermTreeLevel::Delete)?;
                    }
                }
            }
            ctx.merge_resolved_write_check(
                mutations.iter().map(|mutation| {
                    let level = match mutation {
                        KvResolvedMutation::Delete { .. } | KvResolvedMutation::Reap { .. } => {
                            PermTreeLevel::Delete
                        }
                        _ => PermTreeLevel::Write,
                    };
                    (mutation.collection(), level)
                }),
                rls_write_check,
            )
        }

        // No-op: index DDL. It describes the collection rather than acting on
        // its rows, and is authorized as DDL rather than against a level.
        KvOp::RegisterIndex { .. }
        | KvOp::DropIndex { .. }
        | KvOp::RegisterSortedIndex { .. }
        | KvOp::DropSortedIndex { .. } => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::KvOp;

    use super::super::plan::test_support::{
        apply, assert_refused, cache_with_tree, injected_resources, readable, sorted,
    };
    use crate::bridge::envelope::PhysicalPlan;

    /// A key-value get is narrowed to the readable subtree.
    #[test]
    fn get_receives_the_subtree_filter() {
        let cache = cache_with_tree("sessions");
        let mut plan = PhysicalPlan::Kv(KvOp::Get {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "sessions",
            ),
            key: b"k1".to_vec(),
            rls_filters: Vec::new(),
            surrogate_ceiling: None,
            system_time: nodedb_types::SystemTimeScope::Current,
        });
        assert!(apply(&mut plan, &cache).is_ok());
        match &plan {
            PhysicalPlan::Kv(KvOp::Get { rls_filters, .. }) => {
                assert_eq!(sorted(injected_resources(rls_filters)), readable());
            }
            other => panic!("plan shape changed: {other:?}"),
        }
    }

    /// A TTL probe on a governed collection discloses that a hidden key
    /// exists.
    #[test]
    fn get_ttl_is_refused_under_a_tree() {
        let cache = cache_with_tree("sessions");
        let mut plan = PhysicalPlan::Kv(KvOp::GetTtl {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "sessions",
            ),
            key: b"k1".to_vec(),
        });
        assert_refused(apply(&mut plan, &cache), "sessions");
    }

    /// A sorted-index read names no collection, so a permission tree anywhere
    /// in the tenant refuses it: its ranked keys come from stored rows and
    /// carry no slot the subtree filter could go in.
    #[test]
    fn sorted_index_read_is_refused_under_a_tree() {
        let cache = cache_with_tree("scores");
        let mut plan = PhysicalPlan::Kv(KvOp::SortedIndexTopK {
            index_name: "leaderboard".into(),
            k: 10,
            system_time: nodedb_types::SystemTimeScope::Current,
        });
        match apply(&mut plan, &cache) {
            Err(crate::Error::PolicyUnenforceable { detail }) => {
                assert!(detail.contains("sorted-index"), "got {detail}")
            }
            other => panic!("expected PolicyUnenforceable refusal, got {other:?}"),
        }
    }

    /// With no tree in the tenant the read is untouched, so an authorized
    /// caller sees exactly what it saw before.
    #[test]
    fn sorted_index_read_without_a_tree_is_untouched() {
        use super::super::plan::test_support::apply_without_tree;

        let mut plan = PhysicalPlan::Kv(KvOp::SortedIndexTopK {
            index_name: "leaderboard".into(),
            k: 10,
            system_time: nodedb_types::SystemTimeScope::Current,
        });
        let before = plan.clone();
        assert!(apply_without_tree(&mut plan).is_ok());
        assert_eq!(plan, before);
    }

    #[test]
    fn getset_receives_subtree_filter_and_cas_is_refused_under_tree() {
        let cache = cache_with_tree("sessions");
        let coll =
            nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "sessions");
        let mut getset = PhysicalPlan::Kv(KvOp::GetSet {
            collection: coll.clone(),
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            key: b"k1".to_vec(),
            new_value: b"v2".to_vec(),
            surrogate: nodedb_types::Surrogate(1),
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        });
        assert!(apply(&mut getset, &cache).is_ok());
        match &getset {
            PhysicalPlan::Kv(KvOp::GetSet { rls_filters, .. }) => {
                assert_eq!(sorted(injected_resources(rls_filters)), readable());
            }
            other => panic!("plan shape changed: {other:?}"),
        }

        let mut cas = PhysicalPlan::Kv(KvOp::Cas {
            collection: coll,
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            key: b"k1".to_vec(),
            expected: b"v1".to_vec(),
            new_value: b"v2".to_vec(),
            surrogate: nodedb_types::Surrogate(1),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        });
        assert_refused(apply(&mut cas, &cache), "sessions");
    }

    fn write_predicate_bytes(check: &nodedb_types::RlsWriteCheck) -> &[u8] {
        match check {
            nodedb_types::RlsWriteCheck::Predicate(bytes) => bytes.as_slice(),
            other => panic!("expected Predicate check, got {other:?}"),
        }
    }

    #[test]
    fn kv_put_delete_and_insert_if_absent_enforce_resource_subtree() {
        let cache = cache_with_tree("sessions");
        let coll =
            nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "sessions");

        let mut put = PhysicalPlan::Kv(KvOp::Put {
            collection: coll.clone(),
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            key: b"k1".to_vec(),
            value: Vec::new(),
            ttl_ms: 0,
            surrogate: nodedb_types::Surrogate(1),
            returning: None,
            rls_filters: Vec::new(),
            provenance: None,
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        });
        assert!(apply(&mut put, &cache).is_ok());
        match &put {
            PhysicalPlan::Kv(KvOp::Put {
                rls_write_check, ..
            }) => {
                assert_eq!(
                    sorted(injected_resources(write_predicate_bytes(rls_write_check))),
                    vec!["doc_a".to_owned()]
                );
            }
            other => panic!("unexpected plan: {other:?}"),
        }

        let mut del = PhysicalPlan::Kv(KvOp::Delete {
            collection: coll.clone(),
            keys: vec![b"k1".to_vec()],
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            returning: None,
            rls_filters: Vec::new(),
            provenance: None,
        });
        assert!(apply(&mut del, &cache).is_ok());
        match &del {
            PhysicalPlan::Kv(KvOp::Delete {
                rls_write_check, ..
            }) => {
                assert_eq!(
                    sorted(injected_resources(write_predicate_bytes(rls_write_check))),
                    vec!["doc_a".to_owned()]
                );
            }
            other => panic!("unexpected plan: {other:?}"),
        }

        let mut bad_iia = PhysicalPlan::Kv(KvOp::InsertIfAbsent {
            collection: coll.clone(),
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            key: b"k1".to_vec(),
            value: nodedb_types::json_to_msgpack_or_empty(
                &serde_json::json!({ "doc_id": "doc_c" }),
            ),
            ttl_ms: 0,
            surrogate: nodedb_types::Surrogate(1),
            returning: None,
            rls_filters: Vec::new(),
        });
        assert!(matches!(
            apply(&mut bad_iia, &cache),
            Err(crate::Error::RejectedAuthz { .. })
        ));

        let mut good_iia = PhysicalPlan::Kv(KvOp::InsertIfAbsent {
            collection: coll,
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            key: b"k1".to_vec(),
            value: nodedb_types::json_to_msgpack_or_empty(
                &serde_json::json!({ "doc_id": "doc_a" }),
            ),
            ttl_ms: 0,
            surrogate: nodedb_types::Surrogate(1),
            returning: None,
            rls_filters: Vec::new(),
        });
        assert!(apply(&mut good_iia, &cache).is_ok());
    }

    #[test]
    fn kv_truncate_refuses_under_tree_and_bypasses_for_superuser() {
        use super::super::plan::test_support::{apply_as, superuser_auth};

        let cache = cache_with_tree("sessions");
        let mut plan = PhysicalPlan::Kv(KvOp::Truncate {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "sessions",
            ),
            restart_identity: false,
        });
        assert_refused(apply(&mut plan, &cache), "sessions");
        assert!(apply_as(&mut plan, &cache, &superuser_auth()).is_ok());
    }
}
