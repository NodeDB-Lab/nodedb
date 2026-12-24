// SPDX-License-Identifier: BUSL-1.1

//! RLS resolution for key-value engine operations.

use nodedb_physical::physical_plan::{KvBatchIntent, KvOp};
use nodedb_query::msgpack_scan::{KvBodyShape, kv_body_shape};
use nodedb_types::{CollectionKey, QualifiedCollection};

use super::context::RlsCtx;
use super::filters::get_rls_write;
use crate::data::executor::handlers::kv::raw_body::KvRawColumn;

/// Admit one body a write supplies whole. A raw body is judged under the
/// collection's value column, as the row a read shows.
fn admit_kv_body(
    ctx: &RlsCtx<'_>,
    collection: &QualifiedCollection,
    body: &[u8],
) -> crate::Result<()> {
    if kv_body_shape(body) != KvBodyShape::Raw
        || get_rls_write(ctx.store, ctx.tenant_id, collection.as_str(), ctx.auth)?.is_empty()
    {
        return ctx.admit_write_image(collection, body);
    }
    let database_id = QualifiedCollection::database_of_stored(collection.as_str())?;
    let key = CollectionKey::from_qualified_str(database_id, collection.as_str())?;
    let stored = ctx
        .catalog
        .get_collection(database_id, ctx.tenant_id, key.name())?;
    let column = stored
        .as_ref()
        .map(KvRawColumn::of_stored)
        .unwrap_or_default();
    ctx.admit_write_image(collection, &column.named_body(body)?)
}

/// Exhaustive over [`KvOp`] so a new key-value operation forces a decision
/// between injecting, refusing, and no-op.
pub(super) fn inject_kv(ctx: &RlsCtx<'_>, op: &mut KvOp) -> crate::Result<()> {
    match op {
        // Inject: policy travels in `rls_filters`, separate from `filters`, so
        // the handler evaluates RLS fail-closed before user WHERE predicates.
        KvOp::Scan {
            collection,
            rls_filters,
            ..
        } => ctx.set_post_filters(collection, rls_filters),

        // Inject: no pushdown slot, so the handler evaluates post-fetch. An
        // excluded row reads back as absent, indistinguishable from missing.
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
        } => ctx.set_post_filters(collection, rls_filters),

        // Refuse: no row body to filter, and answering discloses that a
        // hidden row exists.
        KvOp::GetTtl { collection, .. } => ctx.refuse_if_policy(
            collection,
            "the reply is a TTL rather than a row body, so the row filter cannot be evaluated \
             and the answer alone discloses that the key exists",
        ),

        // Refuse: the clone materializer streams raw `(key, value)` pairs
        // through a cursor payload with no filter slot.
        KvOp::MaterializeScan { collection, .. } => ctx.refuse_if_policy(
            collection,
            "the materializing scan streams raw stored values through a cursor payload that \
             carries no row filter",
        ),

        // Refuse: plan names only the index, not its owning collection.
        // Falls back to the tenant-wide question.
        KvOp::SortedIndexRank { .. }
        | KvOp::SortedIndexTopK { .. }
        | KvOp::SortedIndexRange { .. }
        | KvOp::SortedIndexCount { .. }
        | KvOp::SortedIndexScore { .. } => ctx.refuse_if_any_policy(
            "a sorted-index read returns ranked keys, a rank, or a count taken from stored rows, \
             and the plan names only the index",
        ),

        // Refuse: the reply is ranked keys, a rank, or a count, with no row
        // body to filter. The plan names the owning collection.
        KvOp::SortedIndexTxnRead { collection, .. } => ctx.refuse_if_policy(
            collection,
            "a sorted-index read returns ranked keys, a rank, or a count taken from stored rows, \
             so the row filter cannot be evaluated",
        ),

        // Admit the incoming value now and ship the predicate so the Data Plane
        // also evaluates any existing stored row overwritten at `key` (and
        // fails closed on `PendingInjection`).
        KvOp::Put {
            collection,
            value,
            rls_filters,
            rls_write_check,
            ..
        }
        | KvOp::Insert {
            collection,
            value,
            rls_filters,
            rls_write_check,
            ..
        } => {
            admit_kv_body(ctx, collection, value)?;
            ctx.set_write_check(collection, rls_write_check)?;
            ctx.set_post_filters(collection, rls_filters)
        }

        KvOp::InsertIfAbsent {
            collection,
            value,
            rls_filters,
            ..
        } => {
            admit_kv_body(ctx, collection, value)?;
            ctx.set_post_filters(collection, rls_filters)
        }

        // Ship the predicate for a merge: a stored row's merged body exists
        // only where it is persisted. `RETURNING` output is a read.
        KvOp::BatchPut {
            collection,
            intent:
                KvBatchIntent::Merge {
                    rls_write_check: merge_check,
                    ..
                },
            rls_filters,
            rls_write_check,
            ..
        } => {
            ctx.set_write_check(collection, rls_write_check)?;
            ctx.set_write_check(collection, merge_check)?;
            ctx.set_post_filters(collection, rls_filters)
        }

        // Admit every incoming entry now and ship the predicate so the Data
        // Plane also gates any existing stored row overwritten at each key.
        KvOp::BatchPut {
            collection,
            entries,
            intent:
                KvBatchIntent::Put
                | KvBatchIntent::Upsert
                | KvBatchIntent::UpsertPreserve { .. }
                | KvBatchIntent::Insert
                | KvBatchIntent::InsertIfAbsent
                | KvBatchIntent::UpdateIfPresent
                | KvBatchIntent::CarryAbsoluteExpiry,
            rls_filters,
            rls_write_check,
            ..
        } => {
            for (_, value) in entries.iter() {
                admit_kv_body(ctx, collection, value)?;
            }
            ctx.set_write_check(collection, rls_write_check)?;
            ctx.set_post_filters(collection, rls_filters)
        }

        // Ship the predicate: the persisted image (merge, removed row,
        // TTL body, field merge) exists only where it's persisted.
        KvOp::InsertOnConflictUpdate {
            collection,
            rls_write_check,
            rls_filters,
            ..
        } => {
            ctx.set_write_check(collection, rls_write_check)?;
            // `RETURNING` output is a read — see the point-write arms above.
            ctx.set_post_filters(collection, rls_filters)
        }

        // Ship the predicate and gate `RETURNING` as a read: the removed row
        // or field merge exists only where it's persisted, and the rows the
        // clause hands back are bounded by the same read policy a `SELECT`
        // by this principal is. Row set of the predicate forms is resolved by
        // the Data Plane scan. Mirrors `ColumnarOp::{Update, Delete}`.
        KvOp::Delete {
            collection,
            rls_write_check,
            rls_filters,
            ..
        }
        | KvOp::FieldSet {
            collection,
            rls_write_check,
            rls_filters,
            ..
        }
        | KvOp::PredicateUpdate {
            collection,
            rls_write_check,
            rls_filters,
            ..
        }
        | KvOp::PredicateDelete {
            collection,
            rls_write_check,
            rls_filters,
            ..
        } => {
            ctx.set_write_check(collection, rls_write_check)?;
            ctx.set_post_filters(collection, rls_filters)
        }

        // Ship the predicate: the TTL body is the stored row, which exists
        // only where it's persisted.
        KvOp::Expire {
            collection,
            rls_write_check,
            ..
        }
        | KvOp::Persist {
            collection,
            rls_write_check,
            ..
        } => ctx.set_write_check(collection, rls_write_check),

        // Ship predicate, refuse under a read policy: the reply is computed
        // from the stored row with no filter slot to hide it.
        KvOp::Incr {
            collection,
            rls_write_check,
            ..
        }
        | KvOp::IncrFloat {
            collection,
            rls_write_check,
            ..
        }
        | KvOp::Cas {
            collection,
            rls_write_check,
            ..
        }
        | KvOp::Transfer {
            collection,
            rls_write_check,
            ..
        } => {
            ctx.refuse_if_policy(collection, KV_COMPUTED_REPLY_REASON)?;
            ctx.set_write_check(collection, rls_write_check)
        }

        // Inject both: read filter gates the old value returned (excluded
        // = absent), write predicate decides `new_value` separately.
        KvOp::GetSet {
            collection,
            rls_filters,
            rls_write_check,
            ..
        } => {
            ctx.set_post_filters(collection, rls_filters)?;
            ctx.set_write_check(collection, rls_write_check)
        }

        // Two independent policies: each side ships its own predicate.
        // Read half refuses for the same reason as the atomics above.
        KvOp::TransferItem {
            source_collection,
            dest_collection,
            source_rls_write_check,
            dest_rls_write_check,
            ..
        } => {
            ctx.refuse_if_policy(source_collection, KV_COMPUTED_REPLY_REASON)?;
            ctx.refuse_if_policy(dest_collection, KV_COMPUTED_REPLY_REASON)?;
            ctx.set_write_check(source_collection, source_rls_write_check)?;
            ctx.set_write_check(dest_collection, dest_rls_write_check)
        }

        // Refuse: removes every row without reading one, so no image
        // exists to evaluate against. Mirrors the document engine's truncate.
        KvOp::Truncate { collection, .. } => ctx.refuse_if_write_policy(
            collection,
            "a truncate removes every row without reading one, so no row image is available",
        ),

        // Recurse: the wrapped op is the intercepted write verbatim.
        KvOp::ResolveWrite(inner) => inject_kv(ctx, inner),

        // No-op: already decided before this write was proposed;
        // re-injecting will replace a verdict with an unevaluable predicate.
        KvOp::ResolvedWrite { .. } => Ok(()),

        // No-op: index DDL writes no user row, so no row policy restricts it.
        KvOp::RegisterIndex { .. }
        | KvOp::DropIndex { .. }
        | KvOp::RegisterSortedIndex { .. }
        | KvOp::DropSortedIndex { .. } => Ok(()),
    }
}

/// Why a read policy cannot be honored by a write that replies with a value
/// derived from the stored row.
const KV_COMPUTED_REPLY_REASON: &str = "the reply is a value computed from the stored row rather than a row body, so the row filter \
     cannot be evaluated against it and the answer alone discloses that the key exists";

#[cfg(test)]
#[path = "kv_tests.rs"]
mod tests;
