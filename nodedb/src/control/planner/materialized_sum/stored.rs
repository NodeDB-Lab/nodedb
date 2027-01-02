// SPDX-License-Identifier: BUSL-1.1

//! Control-Plane resolution of the materialized-sum targets a write addresses
//! through its STORED row rather than through anything the plan carries.
//!
//! `PointDelete` carries no body and `PointUpdate` carries only field
//! assignments, so neither can say which target it contributes to on its own —
//! an empty resolution must not fail such statements outright. `PointPut` /
//! `Upsert` onto an existing row have the reverse gap: a join-column
//! rewrite moves value between TWO targets, but only the body-named one
//! resolves from the plan; the one the row is leaving is readable only from
//! the stored image.
//!
//! [`recon_point_row_value`] is the only plan-time source read: two readers can
//! disagree about where a collection lives, and the Data Plane never
//! resolves this itself (the pk→surrogate map is catalog state, off-limits
//! cross-plane). [`binding_join_keys`](crate::query::binding_join_keys)
//! resolves BOTH the pre- and post-image's join value — one side alone
//! leaves the other target's total wrong by the row's whole value. It reads
//! images, not assignments, because `Put`/`Upsert` form their post-image
//! from the submitted body too.

use nodedb_physical::physical_plan::{DocumentOp, MaterializedSumBinding, UpdateValue};
use nodedb_types::Surrogate;
use nodedb_types::id::TxnId;

use super::coerce::SourceCoercer;
use super::recon::{read_cut, recon_point_row_value};
use super::resolve::lookup_join_value;
use super::resolve_target::ResolvedTargets;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId, TraceId};

/// How a point-shaped write's POST-image is formed.
///
/// The four shapes form it four different ways, and the difference decides what
/// a cross-shard balance is settled from — so it is spelled out rather than
/// inferred from whether a body or an assignment list happens to be empty. An
/// `ON CONFLICT DO UPDATE` with no assignment and a whole-row `PUT` are
/// indistinguishable by that test, and they produce different post-images.
pub(super) enum PostImage<'a> {
    /// The row is removed; there is no post-image.
    Removed,
    /// The stored row with the statement's assignments applied.
    Assigned,
    /// The submitted body, replacing the stored row wholesale.
    Body(&'a [u8]),
    /// The submitted body when no row is stored; when one is, the CONFLICT
    /// branch's merge of the stored row with that same body — the body overlaid
    /// on it when the statement carries no conflict assignments, and the stored
    /// row rewritten by those assignments (with the body answering
    /// `EXCLUDED.col`) when it does.
    BodyOrAssigned(&'a [u8]),
}

/// The source collection whose stored rows are read, and what its balances
/// need of them.
pub(super) struct SumSource<'a> {
    pub state: &'a SharedState,
    pub bindings: &'a [MaterializedSumBinding],
    /// Types a post-image as the source collection stores it.
    pub coercer: &'a SourceCoercer,
    pub tenant_id: TenantId,
    pub database_id: DatabaseId,
    pub trace_id: TraceId,
}

/// The one stored row a point-shaped write rewrites or removes.
pub(super) struct StoredRowScope<'a> {
    /// Source collection as it appears on the plan (db-qualified).
    pub collection: &'a str,
    /// The row's user-facing primary key. Carried for the read plan; identity
    /// for storage addressing is `surrogate` and only `surrogate`.
    pub document_id: &'a str,
    /// Catalog-bound identity of the row, which is what actually addresses it.
    pub surrogate: Surrogate,
    /// The statement's assignments, so a write that rewrites the join column
    /// resolves the target it moves the row ONTO as well as the one it moves it
    /// off. Empty for the shapes that carry no assignments — a delete, and a put
    /// whose post-image is the submitted body.
    pub updates: &'a [(String, UpdateValue)],
    /// How this shape's post-image is formed.
    pub post_image: PostImage<'a>,
    /// The open transaction the write runs in, `None` outside a transaction
    /// block. The stored row is read through its staging overlay, so the
    /// pre-image is the row as this transaction sees it.
    pub txn_id: Option<TxnId>,
}

/// What reading the stored row produced: the write's pre-/post-image pairs
/// and the cut they were read at — from the SAME read that resolved the join
/// values, so a re-read will fold a different snapshot.
pub(super) struct StoredImages {
    /// One pair per row this write touches — at most one, for a point shape.
    pub images: Vec<(Option<nodedb_types::Value>, Option<nodedb_types::Value>)>,
    /// The ordinal of the read cut taken before the read.
    pub observed_at: i64,
}

/// The stored row an op rewrites or removes, or `None` for every op that
/// rewrites none. Exhaustive so a new `DocumentOp` variant must state which
/// side it is on. Covers all four point shapes, including `PointPut`/
/// `Upsert` (a join-column rewrite debits the leaving target, named only by
/// the stored image). `PointInsert`/`BatchInsert` are absent: rows are new
/// by construction, so there's no pre-image to read.
///
/// `txn_id` is the open transaction the write runs in, `None` outside a
/// transaction block.
pub(super) fn stored_row_scope(
    op: &DocumentOp,
    txn_id: Option<TxnId>,
) -> Option<StoredRowScope<'_>> {
    match op {
        // A key unbound in its database names no stored row.
        DocumentOp::PointUpdate {
            collection,
            document_id,
            surrogate,
            updates,
            ..
        } => surrogate.map(|surrogate| StoredRowScope {
            collection: collection.as_str(),
            document_id: document_id.as_str(),
            surrogate,
            updates: updates.as_slice(),
            post_image: PostImage::Assigned,
            txn_id,
        }),
        // A delete assigns nothing: the row's pre-image join value is the whole
        // of what it owes.
        DocumentOp::PointDelete {
            collection,
            document_id,
            surrogate,
            ..
        } => surrogate.map(|surrogate| StoredRowScope {
            collection: collection.as_str(),
            document_id: document_id.as_str(),
            surrogate,
            updates: &[],
            post_image: PostImage::Removed,
            txn_id,
        }),
        // A put replaces the row wholesale, so its post-image is the submitted
        // body — already resolved from the body — and the stored row is needed
        // only for the value it held before.
        DocumentOp::PointPut {
            collection,
            document_id,
            surrogate,
            value,
            ..
        } => Some(StoredRowScope {
            collection: collection.as_str(),
            document_id: document_id.as_str(),
            surrogate: *surrogate,
            updates: &[],
            post_image: PostImage::Body(value.as_slice()),
            txn_id,
        }),
        // On the conflict branch an upsert's post-image is the stored row with
        // `on_conflict_updates` applied, so those assignments decide the target
        // the row moves ONTO exactly as an update's `SET` does. With no stored
        // row it inserts instead, and the submitted body is the post-image.
        DocumentOp::Upsert {
            collection,
            document_id,
            surrogate,
            on_conflict_updates,
            value,
            ..
        } => Some(StoredRowScope {
            collection: collection.as_str(),
            document_id: document_id.as_str(),
            surrogate: *surrogate,
            updates: on_conflict_updates.as_slice(),
            post_image: PostImage::BodyOrAssigned(value.as_slice()),
            txn_id,
        }),
        // A page names one stored row per document: see `stored_row_scopes`.
        DocumentOp::BatchUpsert { .. } => None,
        DocumentOp::PointInsert { .. }
        | DocumentOp::BatchInsert { .. }
        | DocumentOp::ResolveWrite(_)
        | DocumentOp::PointGet { .. }
        | DocumentOp::Scan { .. }
        | DocumentOp::RangeScan { .. }
        | DocumentOp::Register { .. }
        | DocumentOp::RegisterBatch(_)
        | DocumentOp::IndexLookup { .. }
        | DocumentOp::IndexedFetch { .. }
        | DocumentOp::DropIndex { .. }
        | DocumentOp::BackfillIndex { .. }
        | DocumentOp::Truncate { .. }
        | DocumentOp::EstimateCount { .. }
        | DocumentOp::InsertSelect { .. }
        | DocumentOp::UpdateFromJoin { .. }
        | DocumentOp::BulkUpdate { .. }
        | DocumentOp::BulkDelete { .. }
        | DocumentOp::Merge { .. }
        | DocumentOp::MaterializeScan { .. }
        // Already resolved on the plan the resolve pass read.
        | DocumentOp::ResolvedWrite { .. }
        | DocumentOp::ApplyBalanceDelta { .. } => None,
    }
}

/// Every stored row an op rewrites or removes: one per row of a
/// `BatchUpsert` page, each judged as its `Upsert` is, else the one
/// [`stored_row_scope`] names.
pub(super) fn stored_row_scopes(op: &DocumentOp, txn_id: Option<TxnId>) -> Vec<StoredRowScope<'_>> {
    match op {
        DocumentOp::BatchUpsert {
            collection,
            documents,
            surrogates,
            on_conflict_updates,
            ..
        } => documents
            .iter()
            .zip(surrogates)
            .map(|((document_id, value), surrogate)| StoredRowScope {
                collection: collection.as_str(),
                document_id: document_id.as_str(),
                surrogate: *surrogate,
                updates: on_conflict_updates.as_slice(),
                post_image: PostImage::BodyOrAssigned(value.as_slice()),
                txn_id,
            })
            .collect(),
        other => stored_row_scope(other, txn_id).into_iter().collect(),
    }
}

/// Add every target the stored row addresses to `resolved`, and return the
/// write's pre-/post-image pairs so a CROSS-SHARD target's delta can be settled
/// from the SAME read.
///
/// A row that is not there resolves nothing for the shapes that need one: an
/// update or delete whose key matches no row rewrites no stored row and so owes
/// no target anything. That is the ordinary answer, not a failure — the write
/// path reaches the same conclusion about the same absent row. A put or upsert
/// with no stored row still writes: it INSERTS, and its post-image is the
/// submitted body, so it still owes its target the row's whole value.
pub(super) async fn extend_with_stored_row(
    source: &SumSource<'_>,
    scope: &StoredRowScope<'_>,
    resolved: &mut ResolvedTargets,
) -> crate::Result<StoredImages> {
    let &SumSource {
        state,
        bindings,
        coercer,
        tenant_id,
        database_id,
        trace_id,
    } = source;
    // The cut the stored image is validated at, taken before the read.
    let observed_at = read_cut(state).await?;
    let row = recon_point_row_value(
        state,
        tenant_id,
        database_id,
        scope.txn_id,
        scope.collection,
        scope.document_id,
        scope.surrogate,
    )
    .await?;

    let outcome = StoredImages {
        images: images_of(
            scope,
            row.as_ref(),
            coercer,
            &crate::control::crs_context::crs_context_for(state),
        )?,
        observed_at,
    };

    if row.is_none() {
        // Nothing stored: the body-driven resolution already covers the only
        // target such a write can address.
        return Ok(outcome);
    }

    // Both sides of every image pair, so a write that rewrites the join column
    // resolves the target it LEAVES and the one it JOINS. The join values are
    // read off the images the deltas will be folded from rather than re-derived
    // from the assignments: the two shapes that carry a body form their
    // post-image from the body as well as from the assignments, and a
    // re-derivation that saw only the assignments will resolve a target the
    // fold never addresses — or miss the one it does.
    let mut rows: Vec<nodedb_types::Value> = Vec::with_capacity(outcome.images.len() * 2);
    for (old, new) in &outcome.images {
        rows.extend(old.iter().cloned());
        rows.extend(new.iter().cloned());
    }
    // One entry per DISTINCT `(target collection, join value)` PAIR across
    // every binding and every source of join values, mirroring the
    // body-driven resolution: a write whose old and new join keys are the
    // same resolves that target once, while two bindings that share a join
    // column and name different targets each keep their own entry.
    // `ResolvedTargets` enforces the dedupe.
    for binding in bindings {
        let join_values = crate::query::binding_join_keys_value(
            binding,
            &[],
            &rows,
            &crate::control::crs_context::crs_context_for(state),
        )?;
        for join_value in join_values {
            resolved
                .resolve(&binding.target_collection, join_value, async |v| {
                    lookup_join_value(state, binding, v, tenant_id, database_id, trace_id)
                        .await
                        .map(Some)
                })
                .await?;
        }
    }
    Ok(outcome)
}

/// The pre-/post-image pairs `scope` produces against `stored`, with each
/// post-image coerced under the source collection's declared schema so settled
/// deltas match the values the Data Plane stores.
///
/// One pair at most: a point write touches one row. An empty result is a write
/// that rewrites nothing at all — an update or delete whose key matched no row.
fn images_of(
    scope: &StoredRowScope<'_>,
    stored: Option<&nodedb_types::Value>,
    coercer: &SourceCoercer,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Vec<(Option<nodedb_types::Value>, Option<nodedb_types::Value>)>> {
    let assigned = |old: &nodedb_types::Value| {
        let mut post = crate::query::apply_update_assignments_value(old, scope.updates, crs)?;
        coercer.coerce_row(&mut post, crs)?;
        Ok::<_, crate::Error>(post)
    };
    let coerced_body = |body: &[u8]| -> crate::Result<Option<nodedb_types::Value>> {
        let Some(mut post) = decode_body(body) else {
            return Ok(None);
        };
        coercer.coerce_row(&mut post, crs)?;
        Ok(Some(post))
    };
    Ok(match (&scope.post_image, stored) {
        (PostImage::Removed, Some(old)) => vec![(Some(old.clone()), None)],
        (PostImage::Assigned, Some(old)) => vec![(Some(old.clone()), Some(assigned(old)?))],
        (PostImage::Body(body), Some(old)) => {
            vec![(Some(old.clone()), coerced_body(body)?)]
        }
        (PostImage::Body(body), None) => vec![(None, coerced_body(body)?)],
        (PostImage::BodyOrAssigned(body), Some(old)) => {
            // The CONFLICT branch. The submitted body is half of the answer —
            // it is what `EXCLUDED.col` resolves to, and it is what an upsert
            // with no conflict assignments merges over the stored row. A body
            // that will not decode carries no column either form can read, so
            // it stands in as an empty row: `EXCLUDED.col` is then NULL, which
            // is what the evaluator answers for a column the excluded row does
            // not carry.
            let submitted = decode_body(body)
                .unwrap_or_else(|| nodedb_types::Value::Object(Default::default()));
            let mut post = crate::query::apply_conflict_assignments_value(
                old,
                &submitted,
                scope.updates,
                crs,
            )?;
            coercer.coerce_row(&mut post, crs)?;
            vec![(Some(old.clone()), Some(post))]
        }
        (PostImage::BodyOrAssigned(body), None) => vec![(None, coerced_body(body)?)],
        // Nothing stored and nothing submitted: the write rewrites no row.
        (PostImage::Removed | PostImage::Assigned, None) => Vec::new(),
    })
}

/// Decode a submitted MessagePack body, preserving `nodedb_types::Value` tags.
///
/// A body that will not decode carries no column any binding can read, so it
/// contributes no delta — the same conclusion the Data-Plane hook reaches for a
/// submitted body it cannot decode.
fn decode_body(body: &[u8]) -> Option<nodedb_types::Value> {
    crate::data::executor::response_codec::decode_row_body(body).ok()
}

#[cfg(test)]
#[path = "stored_tests.rs"]
mod tests;
