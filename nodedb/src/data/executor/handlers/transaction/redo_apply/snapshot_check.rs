// SPDX-License-Identifier: BUSL-1.1

//! The serialization check of a single-shard commit's redo: its reads and
//! its keyed writes against the snapshot its reads observed.
//!
//! The check runs inside the apply, after the validate pass and before any
//! write, against the versions this replica stored at the record's log
//! position. Every replica stored the same versions there, so every one
//! reaches one verdict, and nothing commits between the check and the
//! install. A refused record leaves no WAL record behind: the funnel
//! cancels the record of an apply that answers with a refusal. Restart
//! replay runs the check on a record whose install has no outcome, at the
//! record's place in the stream, against the commit boundary its WAL holds.

use nodedb_types::calvin::VersionedReadEntry;

use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use crate::wal::RedoSubRecord;

use super::sub_ops::kv_ttl_change;
use super::write_keys::redo_writes;

impl CoreLoop {
    /// Refuse a committed redo whose transaction read or replaces a row that
    /// holds a committed version above `snapshot`, or changes only the expiry
    /// of a KV row that expired by `judged_at_ms`, the commit's instant.
    ///
    /// `SerializationConflict` is final on every replica. A store that does
    /// not read is a `RetryableRefusal`: the failure is this node's, not the
    /// record's.
    pub(super) fn check_redo_snapshot(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        reads: &[VersionedReadEntry],
        ops: &[RedoSubRecord],
        snapshot: i64,
        judged_at_ms: i64,
    ) -> Result<(), ErrorCode> {
        let vshard = task.request.vshard_id.as_u32();
        let unreadable = |error: crate::Error| snapshot_store_unreadable(vshard, error);
        // A snapshot more than the commit window behind the commit's ordinal
        // can predate a history purge on some replica. The window check reads
        // only values the commit carries, so every replica refuses it alike.
        let ordinal = self.apply_scope.replicated_ordinal;
        if !self.snapshot_within_window(snapshot, ordinal) {
            return Err(snapshot_outside_window(snapshot, ordinal, vshard));
        }
        if !self
            .txn_reads_unchanged(task, tid, reads, snapshot)
            .map_err(unreadable)?
        {
            return Err(read_moved_past_snapshot(snapshot, vshard));
        }
        if !self
            .txn_writes_unchanged(task, tid, &redo_writes(ops), snapshot)
            .map_err(unreadable)?
        {
            return Err(write_moved_past_snapshot(snapshot, vshard));
        }
        let database_id = task.request.database_id.as_u64();
        if ops
            .iter()
            .any(|sub| self.changes_expired_kv_row(database_id, tid, sub, judged_at_ms))
        {
            return Err(ttl_change_on_expired_row(vshard));
        }
        Ok(())
    }

    /// Whether `sub` changes only the expiry of a KV row that expired by
    /// `judged_at_ms`. Every other reader already sees that row as gone, so
    /// the change must not make it live again. A row the wheel already
    /// reaped is refused by the write check, which sees the reap's version.
    pub(super) fn changes_expired_kv_row(
        &self,
        database_id: u64,
        tid: u64,
        sub: &RedoSubRecord,
        judged_at_ms: i64,
    ) -> bool {
        let Some((collection, key)) = kv_ttl_change(sub) else {
            return false;
        };
        let now_ms = u64::try_from(judged_at_ms).unwrap_or(0);
        self.kv_engine
            .get_ttl_meta(database_id, tid, &collection, &key)
            .is_some_and(|meta| meta.has_ttl && meta.expire_at_ms <= now_ms)
    }
}

/// The refusal of a serialization check whose store did not read. The
/// failure is this node's, not the record's, so the refusal is retryable.
pub(super) fn snapshot_store_unreadable(vshard: u32, error: crate::Error) -> ErrorCode {
    ErrorCode::RetryableRefusal {
        reason: format!(
            "the serialization check of a committed redo on vShard {vshard} could not read \
             a store: {error}"
        ),
    }
}

/// The refusal of a commit whose snapshot trails its commit ordinal by more
/// than the snapshot window.
pub(super) fn snapshot_outside_window(
    snapshot: i64,
    ordinal: Option<i64>,
    vshard: u32,
) -> ErrorCode {
    ErrorCode::SerializationConflict {
        detail: format!(
            "the transaction's snapshot {snapshot} trails its commit ordinal {} by more than \
             the snapshot window on vShard {vshard}; retry the transaction",
            ordinal.unwrap_or_default()
        ),
    }
}

/// The refusal of a commit that read a row which holds a committed version
/// above its snapshot.
pub(super) fn read_moved_past_snapshot(snapshot: i64, vshard: u32) -> ErrorCode {
    ErrorCode::SerializationConflict {
        detail: format!(
            "a row the transaction read at snapshot {snapshot} holds a newer committed version \
             on vShard {vshard}; retry the transaction"
        ),
    }
}

/// The refusal of a commit that writes a row which holds a committed
/// version above its snapshot.
pub(super) fn write_moved_past_snapshot(snapshot: i64, vshard: u32) -> ErrorCode {
    ErrorCode::SerializationConflict {
        detail: format!(
            "a row the transaction writes holds a committed version above its snapshot \
             {snapshot} on vShard {vshard}; retry the transaction"
        ),
    }
}

/// The refusal of a commit that changes only the expiry of a KV row that
/// expired before the commit.
pub(super) fn ttl_change_on_expired_row(vshard: u32) -> ErrorCode {
    ErrorCode::SerializationConflict {
        detail: format!(
            "a key whose expiry the transaction changes expired before the commit on vShard \
             {vshard}; retry the transaction"
        ),
    }
}

#[cfg(test)]
#[path = "snapshot_check_tests.rs"]
mod tests;
