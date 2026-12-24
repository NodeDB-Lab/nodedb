// SPDX-License-Identifier: BUSL-1.1

//! Data Plane write-policy gate for KV rows.
//!
//! Every KV write whose image is produced where it is persisted — the merged
//! body of an `ON CONFLICT DO UPDATE`, the row a `DELETE` removes, the row a
//! TTL mutation leaves untouched, a field merge, an atomic's computed value,
//! both sides of a transfer — funnels through here so the policy is decided
//! against the exact bytes about to be written.
//!
//! Two properties this indirection exists to hold:
//!
//! - **One decode rule for the whole engine.** KV never stores Binary Tuples,
//!   so the stored body is always MessagePack and the shared gate is always
//!   called with no strict schema. Spelling that out once stops a caller from
//!   guessing.
//! - **A raw body is judged under its column's name.** A bare scalar has no
//!   field for the predicate to name, so [`admit_named_kv_row`] gives it the
//!   name a read of the row shows. The shared gate refuses a body with no
//!   field names.

use super::raw_body::KvRawColumn;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::rls_write_gate;

/// Decide one KV row body against the compiled write policy.
///
/// [`nodedb_types::WriteGateDecision::AdmitAll`] means no write policy
/// restricts this identity here, and the row is admitted without decoding
/// anything.
fn admit_kv_row(
    rls_write_check: &nodedb_types::RlsWriteCheck,
    body: &[u8],
    key: &[u8],
    tid: u64,
    collection: &str,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    if matches!(
        rls_write_check.decision(),
        nodedb_types::WriteGateDecision::AdmitAll
    ) {
        return Ok(());
    }
    // The key is shown for diagnostics only; a non-UTF-8 key is lossily
    // rendered rather than failing a security decision on its encoding. A
    // KV key is never a document storage key, so it is always the row's
    // own identity, taken verbatim.
    let key_display = String::from_utf8_lossy(key);
    let identity = crate::engine::document::store::RowIdentity::from_user_key(key_display.as_ref());
    // A KV image names its key `id`, as the KV write policy has always
    // read it. KV rows never take the document identity column.
    rls_write_gate::admit_stored_row(
        rls_write_check,
        rls_write_gate::GatedRow {
            body,
            identity: &identity,
            strict_schema: None,
            identity_column: nodedb_types::DEFAULT_IDENTITY_COLUMN,
        },
        tid,
        collection,
        crs,
    )
}

/// [`admit_kv_row`] for a stored body in any shape: a raw body is judged as
/// the row a read shows, under the column `raw` names.
pub(in crate::data::executor) fn admit_named_kv_row(
    rls_write_check: &nodedb_types::RlsWriteCheck,
    raw: &KvRawColumn,
    body: &[u8],
    key: &[u8],
    tid: u64,
    collection: &str,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    if matches!(
        rls_write_check.decision(),
        nodedb_types::WriteGateDecision::AdmitAll
    ) {
        return Ok(());
    }
    let named = raw.named_body(body)?;
    admit_kv_row(rls_write_check, &named, key, tid, collection, crs)
}

impl CoreLoop {
    /// Decide one stored body of `collection` against the write policy, as
    /// [`admit_named_kv_row`] does.
    pub(in crate::data::executor) fn admit_kv_image(
        &self,
        rls_write_check: &nodedb_types::RlsWriteCheck,
        body: &[u8],
        key: &[u8],
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> crate::Result<()> {
        if matches!(
            rls_write_check.decision(),
            nodedb_types::WriteGateDecision::AdmitAll
        ) {
            return Ok(());
        }
        admit_named_kv_row(
            rls_write_check,
            &self.kv_raw_column(database_id, tid, collection),
            body,
            key,
            tid,
            collection,
            &self.crs_context(),
        )
    }
}

/// Reject a write whose `rls_write_check` never ran through planner injection.
pub(in crate::data::executor) fn require_kv_injected(
    rls_write_check: &nodedb_types::RlsWriteCheck,
    collection: &str,
) -> crate::Result<()> {
    if matches!(
        rls_write_check.decision(),
        nodedb_types::WriteGateDecision::DenyNotInjected
    ) {
        return Err(crate::Error::Internal {
            detail: format!(
                "write plan for '{collection}' reached the Data Plane RLS write gate before \
                 RLS injection ran; this is an internal invariant break, not a policy rejection"
            ),
        });
    }
    Ok(())
}

/// Enforce `rls_write_check` (and any `Merge` check) on every row of a planned KV batch.
///
/// Overwriting intents evaluate both any live prior row and the stored post-image so
/// a caller cannot overwrite another owner's row by naming themselves in the new body.
pub(in crate::data::executor) fn admit_kv_batch_rows(
    rls_write_check: &nodedb_types::RlsWriteCheck,
    intent: &nodedb_physical::physical_plan::KvBatchIntent,
    rows: &[super::batch_plan::PlannedKvRow<'_>],
    raw: &KvRawColumn,
    tid: u64,
    collection: &str,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    require_kv_injected(rls_write_check, collection)?;
    let merge_check = match intent {
        nodedb_physical::physical_plan::KvBatchIntent::Merge {
            rls_write_check: merge_check,
            ..
        } => {
            require_kv_injected(merge_check, collection)?;
            Some(merge_check)
        }
        nodedb_physical::physical_plan::KvBatchIntent::Put
        | nodedb_physical::physical_plan::KvBatchIntent::Upsert
        | nodedb_physical::physical_plan::KvBatchIntent::UpsertPreserve { .. }
        | nodedb_physical::physical_plan::KvBatchIntent::Insert
        | nodedb_physical::physical_plan::KvBatchIntent::InsertIfAbsent
        | nodedb_physical::physical_plan::KvBatchIntent::UpdateIfPresent => None,
    };
    let check_prior = matches!(
        intent,
        nodedb_physical::physical_plan::KvBatchIntent::Put
            | nodedb_physical::physical_plan::KvBatchIntent::Upsert
            | nodedb_physical::physical_plan::KvBatchIntent::UpsertPreserve { .. }
            | nodedb_physical::physical_plan::KvBatchIntent::UpdateIfPresent
            | nodedb_physical::physical_plan::KvBatchIntent::Merge { .. }
    );
    for row in rows {
        if check_prior && let Some(prior) = row.prior.as_deref() {
            admit_named_kv_row(rls_write_check, raw, prior, row.key, tid, collection, crs)?;
            if let Some(mc) = merge_check {
                admit_named_kv_row(mc, raw, prior, row.key, tid, collection, crs)?;
            }
        }
        admit_named_kv_row(
            rls_write_check,
            raw,
            &row.stored,
            row.key,
            tid,
            collection,
            crs,
        )?;
        if let Some(mc) = merge_check {
            admit_named_kv_row(mc, raw, &row.stored, row.key, tid, collection, crs)?;
        }
    }
    Ok(())
}
