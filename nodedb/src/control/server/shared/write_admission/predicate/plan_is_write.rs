// SPDX-License-Identifier: BUSL-1.1

//! The one consolidated write-class predicate.
//!
//! `plan_is_write` is the single source of truth for "does this plan mutate
//! shard key state" — used by the SPSC enqueue chokepoint and (in a follow-up
//! change) by the write-admission gate's lock acquisition. It is DERIVED from
//! the exhaustive [`required_permission`] mapping rather than re-listing the
//! write op variants, so there is exactly one place the write/read split is
//! decided and a new `PhysicalPlan` variant cannot silently miss it.

use crate::bridge::envelope::PhysicalPlan;
use crate::control::security::identity::{Permission, required_permission};
use nodedb_physical::physical_plan::{ColumnarOp, MetaOp};

/// Whether a physical plan is a base-state write — one that mutates a shard's
/// committed key state and therefore must pass the write-admission gate.
///
/// Derived from the exhaustive [`required_permission`] mapping: a plan is a
/// base-state write iff it requires [`Permission::Write`], MINUS the
/// per-transaction overlay / savepoint control ops. DDL / schema changes
/// ([`Permission::Alter`], `Create`, `Drop`, `Admin`) are excluded by
/// `required_permission` already — they are not part of the transactional
/// read/write set the gate serializes.
///
/// The carve-out ops below require Write permission but stage into the
/// transaction's overlay rather than committed base state (the real base write
/// happens at COMMIT via `MetaOp::TransactionBatch`, which IS a write here), so
/// they are Exempt from the gate — not a third write classification, only the
/// overlay ops subtracted from the one write set.
///
/// A columnar truncate that erases history requires [`Permission::Admin`]. It
/// still clears base state, so it is added to the write set here.
///
/// A columnar resolve pass (`ColumnarOp::ResolveDml`) requires the `Write`
/// grant but mutates nothing: it reports the rows a governed UPDATE/DELETE
/// writes. It is subtracted from the write set, so it routes as a read to
/// the node that holds its rows.
pub fn plan_is_write(plan: &PhysicalPlan) -> bool {
    if matches!(
        plan,
        PhysicalPlan::Columnar(ColumnarOp::Truncate {
            erase_history: true,
            ..
        })
    ) {
        return true;
    }
    if matches!(
        plan,
        PhysicalPlan::Columnar(ColumnarOp::ResolveDml { .. })
            | PhysicalPlan::Meta(
                MetaOp::StageWrite { .. }
                    | MetaOp::MarkSavepoint { .. }
                    | MetaOp::RollbackToSavepoint { .. }
                    | MetaOp::StageSourcePage { .. }
                    | MetaOp::ClassifyStagedWrite { .. },
            )
    ) {
        return false;
    }
    matches!(required_permission(plan), Permission::Write)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_physical::physical_plan::{DocumentOp, KvOp};

    #[test]
    fn point_get_is_not_a_write() {
        let plan = PhysicalPlan::Document(DocumentOp::PointGet {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "c",
            ),
            document_id: "d".into(),
            surrogate: None,
            pk_bytes: Vec::new(),
            rls_filters: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
            valid_at_ms: None,
            include_version: false,
        });
        assert!(!plan_is_write(&plan));
    }

    #[test]
    fn kv_put_is_a_write() {
        let plan = PhysicalPlan::Kv(KvOp::Put {
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "c",
            ),
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            ttl_ms: 0,
            surrogate: nodedb_types::Surrogate::new(1),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: Vec::new(),
            provenance: None,
        });
        assert!(plan_is_write(&plan));
    }

    #[test]
    fn cancel_meta_op_is_not_a_write() {
        let plan = PhysicalPlan::Meta(MetaOp::Cancel {
            target_request_id: crate::types::RequestId::new(1),
        });
        assert!(!plan_is_write(&plan));
    }

    /// Both truncate shapes clear base state, whatever permission each needs.
    #[test]
    fn a_columnar_truncate_is_a_write_with_or_without_erase_history() {
        for erase_history in [false, true] {
            let plan = PhysicalPlan::Columnar(ColumnarOp::Truncate {
                collection: nodedb_types::QualifiedCollection::new(
                    nodedb_types::DatabaseId::DEFAULT,
                    "c",
                ),
                restart_identity: false,
                system_from: None,
                erase_history,
                provenance: None,
            });
            assert!(plan_is_write(&plan), "erase_history = {erase_history}");
        }
    }

    /// The resolve pass needs the `Write` grant, and it writes nothing.
    #[test]
    fn a_columnar_resolve_pass_is_not_a_write() {
        let plan = PhysicalPlan::Columnar(ColumnarOp::ResolveDml {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "c",
            ),
            filters: Vec::new(),
            updates: Vec::new(),
            is_update: false,
            rls_write_check: nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
        });
        assert_eq!(required_permission(&plan), Permission::Write);
        assert!(!plan_is_write(&plan));
    }
}
