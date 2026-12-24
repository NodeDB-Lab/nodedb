// SPDX-License-Identifier: Apache-2.0

//! How a KV batch put treats a key that is already stored.

use nodedb_types::RlsWriteCheck;

use super::ttl_mode::KvZeroTtl;
use crate::physical_plan::document::UpdateValue;

/// The rule `KvOp::BatchPut` applies to each entry's key.
///
/// A key the batch names twice is judged against the batch's own earlier
/// entry, as one statement's rows are judged in row order.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Default,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub enum KvBatchIntent {
    /// Overwrite every key. Reports the keys the batch created as
    /// `inserted`. RESP `MSET` and the native batch put.
    #[default]
    Put,
    /// SQL `UPSERT` where every row supplies an explicit TTL (or `ttl: 0` to
    /// clear). Overwrites every key and reports every entry written as
    /// `affected`, as one `KvOp::Put` per row does.
    Upsert,
    /// SQL `UPSERT` where at least one row omits `ttl` (or supplies `NULL`).
    /// `zero_ttls` gives the per-entry rule when `entry_ttls_ms[i] == 0`
    /// (`Preserve` keeps a live key's expiry, `Clear` clears it). Depends on
    /// stored state, so it resolves to a mutation list before proposal or WAL
    /// append.
    UpsertPreserve {
        #[serde(default)]
        zero_ttls: Vec<KvZeroTtl>,
    },
    /// SQL `INSERT`: a stored or repeated key refuses the whole batch with
    /// `unique_violation` (SQLSTATE 23505). Nothing is written then.
    Insert,
    /// SQL `INSERT ... ON CONFLICT DO NOTHING`: a stored or repeated key is
    /// skipped. Reports the entries written as `affected`. Which rows are
    /// written depends on stored state, so the batch resolves to a mutation
    /// list before it is proposed or journaled.
    InsertIfAbsent,
    /// RESP `SET key value XX`: an absent key is skipped, a stored key is
    /// overwritten. Reports the entries written as `affected`. Which rows
    /// are written depends on stored state, so the batch resolves to a
    /// mutation list before it is proposed or journaled.
    UpdateIfPresent,
    /// SQL `INSERT ... ON CONFLICT (key) DO UPDATE SET ...`: an absent key
    /// stores its entry, a stored or repeated key stores the merge of
    /// `updates` into the stored body. `rls_write_check` decides each body
    /// that persists. `zero_ttls` gives the per-entry rule when
    /// `entry_ttls_ms[i] == 0` (defaults to `Preserve`). Resolves to a
    /// mutation list before it is proposed or journaled, as
    /// `KvOp::InsertOnConflictUpdate` does under a policy.
    Merge {
        updates: Vec<(String, UpdateValue)>,
        rls_write_check: RlsWriteCheck,
        #[serde(default)]
        zero_ttls: Vec<KvZeroTtl>,
    },
    /// Overwrite each key with the absolute expiry instant its
    /// `entry_ttls_ms` slot carries, installed verbatim. `0` stores the key
    /// with no expiry. Cross-shard `TRANSFER_ITEM` writes its destination row
    /// under it.
    CarryAbsoluteExpiry,
}

impl KvBatchIntent {
    /// Whether the rows this intent writes depend on stored state. Such a
    /// batch resolves to a mutation list first, so a replica and a WAL replay
    /// store exactly the rows the leader decided.
    pub fn depends_on_stored_rows(&self) -> bool {
        match self {
            KvBatchIntent::UpsertPreserve { .. }
            | KvBatchIntent::InsertIfAbsent
            | KvBatchIntent::UpdateIfPresent
            | KvBatchIntent::Merge { .. } => true,
            KvBatchIntent::Put
            | KvBatchIntent::Upsert
            | KvBatchIntent::Insert
            | KvBatchIntent::CarryAbsoluteExpiry => false,
        }
    }

    /// How entry `index` treats `entry_ttls_ms[index] == 0`.
    pub fn zero_ttl_at(&self, index: usize) -> KvZeroTtl {
        match self {
            KvBatchIntent::UpsertPreserve { zero_ttls }
            | KvBatchIntent::Merge { zero_ttls, .. } => {
                zero_ttls.get(index).copied().unwrap_or(KvZeroTtl::Preserve)
            }
            KvBatchIntent::Put
            | KvBatchIntent::Upsert
            | KvBatchIntent::Insert
            | KvBatchIntent::InsertIfAbsent
            | KvBatchIntent::UpdateIfPresent
            | KvBatchIntent::CarryAbsoluteExpiry => KvZeroTtl::Clear,
        }
    }
}
