// SPDX-License-Identifier: BUSL-1.1

//! Settling a CROSS-SHARD materialized-sum balance for a write whose delta is a
//! difference between two row images.
//!
//! # Why the insert path is not enough
//!
//! [`append_cross_shard_balance_tasks`](super::cross_shard) settles the shapes
//! whose delta the plan already determines: an insert's rows are new by
//! construction, so the whole of each row's value is credited and there is no
//! pre-image to subtract. Every other shape's delta is a difference — an
//! UPDATE's `new − old`, a DELETE's `−old`, a join-key MOVE's `−old` on one
//! target and `+new` on another, a PUT or UPSERT onto an existing row — and the
//! plan carries only one of the two images.
//!
//! The Control Plane already reads the other one. [`super::stored`] does a
//! routed point read for the point shapes and [`super::recon`] scans the
//! predicate for the bulk ones, both so the join values can be resolved at all.
//! Those images are folded HERE, in the same pass, from the same read: a second
//! pass will fold a different snapshot, and two snapshots is two totals.
//!
//! # Deferral is the ABSENCE of a resolution
//!
//! A settled binding's `(target collection, join value)` pairs are removed from
//! the source op's `resolved_sum_targets` before the plan leaves the Control
//! Plane — the pair, so a settled binding never strips the resolution of a
//! sibling binding that happens to read the same join column. The Data
//! Plane skips a delta whose binding is not co-resident AND whose join value it
//! holds no resolution for, so the delta lands exactly once — on the
//! [`ApplyBalanceDelta`](DocumentOp::ApplyBalanceDelta) task appended here,
//! homed on the target's vShard and dual-homed with the source write through
//! Calvin.
//!
//! Nothing is added to the source op to say so. A marker field will have to be
//! spelled on seven more plan variants and seven more replicated-write
//! variants, and every one of them is a place the marker and the appended task
//! can disagree. The resolution IS the marker: the plane-neutral
//! [`sum_target_is_co_resident`](crate::query::sum_target_is_co_resident) tells
//! both planes which bindings can ride the source transaction, and for the rest
//! the presence of a resolved surrogate is what says "nobody else is applying
//! this one".
//!
//! The staged-transaction expanders for `MERGE`, `UPDATE ... FROM` and
//! `INSERT ... SELECT` run this same pass on the point writes they emit. The
//! autocommit orchestrators resolve their rows through
//! [`resolve_sum_targets_for_bodies`](super::resolve::resolve_sum_targets_for_bodies)
//! and apply on the source's vShard alone, so they fold co-resident targets
//! only. A source with a cross-shard target never reaches them: every
//! protocol runs such a statement through the expanders in an implicit
//! transaction
//! ([`statement_needs_implicit_txn`](crate::control::server::shared::txn_route::statement_needs_implicit_txn)).
//!
//! # The images are only as good as the version they were read at
//!
//! The read happens before execution, so the source rows can move underneath
//! it, and a delta folded from a moved image is a wrong total that nothing
//! downstream can detect. So every settlement stamps the read it was folded
//! from as a [`ReadSetEntry`], at the read cut the read took first. The entry
//! travels on the transaction's read-set, and the source core's apply votes
//! ABORT — before any row is mutated — when a committed version of the rows
//! it was folded from has an ordinal above that cut. The statement then
//! retries against a fresh read.

use rust_decimal::Decimal;

use nodedb_physical::physical_plan::{
    DocumentOp, MaterializedSumBinding, PhysicalPlan, ResolvedSumTarget, SumTargetKey,
    resolved_sum_surrogate,
};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
use nodedb_types::id::TxnId;
use nodedb_types::{CollectionKey, Surrogate};

use crate::control::server::shared::session::read_set::{
    EngineTag, ReadKey, ReadPoint, ReadSetEntry,
};
use crate::engine::document::store::StorageKey;
use crate::query::{sum_target_is_co_resident, sum_target_vshard};
use crate::types::{DatabaseId, TenantId};

/// One source write's plan-time images, ready to settle.
pub(super) struct SettleInput<'a> {
    /// Source collection as it appears on the plan (db-qualified).
    pub source_collection: &'a str,
    /// The write's pre-/post-image pairs, one per row it touches.
    ///
    /// `None` on the left is an insert-shaped row and `None` on the right a
    /// delete-shaped one; a join-key MOVE is one pair whose two images carry
    /// different join values, and the fold derives the two-target split itself.
    pub images: &'a [(Option<nodedb_types::Value>, Option<nodedb_types::Value>)],
    /// The ONE source row a point-shaped write rewrites, so the OCC entry names
    /// that row. `None` for a predicate-shaped write, whose observation is the
    /// whole collection and whose entry is collection-scoped accordingly.
    pub source_row: Option<Surrogate>,
    /// The ordinal of the read cut the images' read took before it read.
    pub observed_at: i64,
    /// Resolves SRIDs in the binding's value expression.
    pub crs: &'a nodedb_crs::CrsContext<'a>,
}

/// What settling produced.
pub(super) struct Settlement {
    /// Balance tasks to append to the plan.
    pub tasks: Vec<PhysicalTask>,
    /// `(target collection, join value)` pairs whose delta now travels on one
    /// of those tasks. The caller removes them from the source op's resolution
    /// — that removal is the whole of the deferral signal.
    ///
    /// Keyed on the PAIR, never on the value: two bindings of one source can
    /// share a join column, and shipping one binding's value will otherwise
    /// strip the other binding's resolution and silently drop its delta.
    pub shipped: Vec<SumTargetKey>,
    /// Read-set entries covering the images the deltas were folded from.
    pub reads: Vec<ReadSetEntry>,
}

impl Settlement {
    /// A settlement that settled nothing — the answer for a source collection
    /// that drives no binding, and for one whose targets are all co-resident.
    pub(super) fn empty() -> Self {
        Self {
            tasks: Vec::new(),
            shipped: Vec::new(),
            reads: Vec::new(),
        }
    }
}

/// Ship every CROSS-SHARD binding's balance for `input` on a task of its own.
///
/// Issues no lookup: `resolved` is the resolution the caller's own pass already
/// produced, and every join value these images can address is in it — both
/// derive their join values from the same plane-neutral rule over the same
/// rows.
///
/// A join value the resolution does not carry is
/// [`MaterializedSumTargetNotFound`](crate::Error::MaterializedSumTargetNotFound):
/// the row addresses a target that does not exist, and failing the statement is
/// what the resolution pass itself does with the same finding. Shipping nothing
/// instead will leave the stored total short of the `SUM(...)` over the source
/// rows.
pub(super) fn settle_cross_shard_images(
    bindings: &[MaterializedSumBinding],
    input: &SettleInput<'_>,
    resolved: &[ResolvedSumTarget],
    txn_id: Option<TxnId>,
    tenant_id: TenantId,
    database_id: DatabaseId,
) -> crate::Result<Settlement> {
    let mut settlement = Settlement::empty();
    let source = CollectionKey::from_qualified_str(database_id, input.source_collection)?;
    for binding in bindings {
        if sum_target_is_co_resident(source, &binding.target_collection) {
            // One core owns both rows: the balance rides the source write's own
            // transaction and is atomic for free.
            continue;
        }
        let mut folded: Vec<crate::query::BindingDelta> = Vec::new();
        for (old, new) in input.images {
            folded.extend(crate::query::binding_image_deltas_value(
                binding,
                old.as_ref(),
                new.as_ref(),
                input.crs,
            )?);
        }
        for (join_value, delta) in crate::query::coalesce_binding_deltas(folded)? {
            // A zero net delta leaves the stored total unchanged, so the
            // read-modify-write on the target will rewrite the row
            // byte-for-byte. Shipping a task for it will also make an
            // otherwise single-shard statement multi-shard for nothing. The
            // join value is still recorded as shipped: the source core must not
            // apply it either, and applying nothing is what it does when the
            // resolution is absent.
            let shipped_key = SumTargetKey::new(&binding.target_collection, &join_value);
            if !settlement.shipped.contains(&shipped_key) {
                settlement.shipped.push(shipped_key);
            }
            if delta == Decimal::ZERO {
                continue;
            }
            let surrogate =
                resolved_sum_surrogate(resolved, &binding.target_collection, &join_value)
                    .ok_or_else(|| crate::Error::MaterializedSumTargetNotFound {
                        target_collection: binding.target_collection.clone(),
                        join_column: binding.join_column.clone(),
                        join_value: join_value.clone(),
                    })?;
            settlement.tasks.push(balance_task(BalanceTaskSpec {
                txn_id,
                database_id,
                tenant_id,
                binding,
                surrogate,
                join_value,
                delta,
            }));
        }
    }

    if !settlement.tasks.is_empty() || !settlement.shipped.is_empty() {
        settlement
            .reads
            .push(image_read_entry(input, tenant_id, database_id));
    }
    Ok(settlement)
}

/// Everything one appended balance task needs.
pub(super) struct BalanceTaskSpec<'a> {
    /// Inherited from the source write: the balance belongs to the same
    /// statement, and a task that lost the transaction will commit on its own.
    pub txn_id: Option<TxnId>,
    pub database_id: DatabaseId,
    pub tenant_id: TenantId,
    pub binding: &'a MaterializedSumBinding,
    /// Target row's identity, resolved on the Control Plane.
    pub surrogate: Surrogate,
    pub join_value: String,
    pub delta: Decimal,
}

/// Build one balance task, homed on the TARGET collection's vShard.
///
/// Shared with the insert path so a balance shipped for an UPDATE and a balance
/// shipped for an INSERT are the same task built the same way.
pub(super) fn balance_task(spec: BalanceTaskSpec<'_>) -> PhysicalTask {
    PhysicalTask {
        tenant_id: spec.tenant_id,
        vshard_id: sum_target_vshard(spec.database_id, &spec.binding.target_collection),
        database_id: spec.database_id,
        plan: PhysicalPlan::Document(DocumentOp::ApplyBalanceDelta {
            collection: nodedb_types::QualifiedCollection::new(
                spec.database_id,
                &spec.binding.target_collection,
            ),
            document_id: StorageKey::for_surrogate(spec.surrogate).to_string(),
            surrogate: spec.surrogate,
            column: spec.binding.target_column.clone(),
            // The exact decimal, as a string: the balance is stored as one for
            // the same reason, and `f64` loses precision past 15 significant
            // digits.
            delta: spec.delta.to_string(),
            join_column: spec.binding.join_column.clone(),
            join_value: spec.join_value,
            declared_primary_key: spec.binding.declared_primary_key.clone(),
        }),
        post_set_op: PostSetOp::None,
        txn_id: spec.txn_id,
    }
}

/// The read-set entry covering the images a settlement was folded from.
///
/// A point-shaped write names the ONE row it rewrites, so the entry is that
/// row's surrogate and only a write to THAT row invalidates it. A
/// predicate-shaped write observed which rows matched, which is a
/// collection-scoped observation: any write to the source collection can add a
/// row the scan never saw or move one it did, so the entry is the
/// collection-scoped predicate — the phantom-safe floor, never an
/// under-approximation.
fn image_read_entry(
    input: &SettleInput<'_>,
    tenant_id: TenantId,
    database_id: DatabaseId,
) -> ReadSetEntry {
    ReadSetEntry {
        engine: EngineTag::Document,
        database_id,
        tenant_id,
        collection: input.source_collection.to_string(),
        key: match input.source_row {
            Some(surrogate) => ReadKey::Point {
                repr: ReadPoint::Surrogate(surrogate.as_u32()),
            },
            None => ReadKey::Predicate,
        },
        // Inside a transaction the image is read through its staging
        // overlay, and a staged write moves no committed version. So the
        // entry aborts the commit when another transaction commits a write
        // to the row after the cut. It never aborts on this transaction's own
        // staged writes, which the image already includes. For a row that
        // exists only in the overlay, the entry asserts that the base still
        // holds no committed write to that surrogate.
        observed_at: Some(input.observed_at),
        home: None,
    }
}

/// Remove every shipped `(target collection, join value)` pair from a
/// resolution, unless a CO-RESIDENT binding of the same source still needs the
/// same pair.
///
/// The removal is the deferral signal, so it has to be exact in both
/// directions: a pair left behind is applied twice, and a pair removed that a
/// co-resident binding still addresses is a delta dropped on the floor. Matching
/// on the join value alone will do both at once when a source drives two
/// bindings that share a join column — the cross-shard one's shipment will
/// strip the co-resident one's entry.
pub(super) fn omit_shipped(
    resolved: &mut Vec<ResolvedSumTarget>,
    shipped: &[SumTargetKey],
    still_needed: &[SumTargetKey],
) {
    resolved.retain(|entry| {
        !shipped.iter().any(|key| entry.matches_key(key))
            || still_needed.iter().any(|key| entry.matches_key(key))
    });
}

/// The `(target collection, join value)` pairs the CO-RESIDENT bindings of
/// `bindings` still address for `images` — the resolution entries
/// [`omit_shipped`] must keep.
pub(super) fn co_resident_target_keys(
    bindings: &[MaterializedSumBinding],
    input: &SettleInput<'_>,
    database_id: DatabaseId,
) -> crate::Result<Vec<SumTargetKey>> {
    let mut keep: Vec<SumTargetKey> = Vec::new();
    let source = CollectionKey::from_qualified_str(database_id, input.source_collection)?;
    for binding in bindings {
        if !sum_target_is_co_resident(source, &binding.target_collection) {
            continue;
        }
        for (old, new) in input.images {
            for entry in crate::query::binding_image_deltas_value(
                binding,
                old.as_ref(),
                new.as_ref(),
                input.crs,
            )? {
                let key = SumTargetKey::new(&binding.target_collection, entry.join_value);
                if !keep.contains(&key) {
                    keep.push(key);
                }
            }
        }
    }
    Ok(keep)
}

#[cfg(test)]
#[path = "settle_tests.rs"]
mod tests;
