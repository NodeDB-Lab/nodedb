// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral savepoint orchestration: SAVEPOINT, RELEASE SAVEPOINT,
//! ROLLBACK TO SAVEPOINT, plus the neutral COMMIT OFFSET parse helper.
//!
//! A Data-Plane core holds one set of staging overlays per transaction,
//! shared by every vShard it hosts. Each savepoint gets a fresh id. The
//! mark and the rewind go through every staged vShard (via the injected
//! [`TxnDataPlane`]), and each core records and rewinds its own overlay
//! positions under that id. The orchestrator also drives the neutral
//! `SessionStore` savepoint stack. The returned [`SavepointError`] converts
//! into a typed `crate::Error`, which every transport renders as `25P01`,
//! `25P02`, `3B001` or `XX000`.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::bridge::envelope::PhysicalPlan;
use crate::event::cdc::CdcOffset;
use crate::types::{TenantId, VShardId};
use nodedb_physical::physical_plan::MetaOp;
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

use super::connection::SessionId;
use super::outcome::TxnDataPlane;
use super::state::TransactionState;
use super::store::SessionStore;

/// Mints savepoint ids. One counter for the process keeps every id unique
/// and larger than every id minted before it, so a transaction's later
/// savepoint always has the larger id.
static NEXT_OVERLAY_SAVEPOINT: AtomicU64 = AtomicU64::new(1);

/// The command name SAVEPOINT reports in its errors.
const SAVEPOINT: &str = "SAVEPOINT";
/// The command name RELEASE SAVEPOINT reports in its errors.
pub(crate) const RELEASE_SAVEPOINT: &str = "RELEASE SAVEPOINT";
/// The command name ROLLBACK TO SAVEPOINT reports in its errors.
pub(crate) const ROLLBACK_TO_SAVEPOINT: &str = "ROLLBACK TO SAVEPOINT";

/// Typed savepoint failure. Each variant converts into the `crate::Error`
/// every transport renders, so pgwire and native send one SQLSTATE.
#[derive(Debug)]
pub enum SavepointError {
    /// `statement` ran outside a transaction block. → `25P01`.
    NoActiveTransaction { statement: &'static str },
    /// SAVEPOINT or RELEASE ran in an aborted transaction block. Only
    /// ROLLBACK or ROLLBACK TO SAVEPOINT leave that state. → `25P02`.
    TransactionAborted,
    /// The session store refused the savepoint stack change. An unknown
    /// name is `3B001`. A vanished session is `25P01`.
    Store(crate::Error),
    /// The overlay mark or rewind on a staged vShard failed. The block is
    /// aborted: its staged state no longer matches the savepoint stack.
    /// → `XX000`.
    OverlayDispatch { message: String },
}

impl From<SavepointError> for crate::Error {
    fn from(error: SavepointError) -> Self {
        match error {
            SavepointError::NoActiveTransaction { statement } => {
                nodedb_types::NodeDbError::no_active_transaction(statement).into()
            }
            SavepointError::TransactionAborted => {
                nodedb_types::NodeDbError::transaction_aborted().into()
            }
            SavepointError::Store(error) => error,
            SavepointError::OverlayDispatch { message } => {
                crate::Error::Internal { detail: message }
            }
        }
    }
}

/// Reject `statement` issued outside a transaction block.
fn require_active_txn(
    sessions: &SessionStore,
    session_id: SessionId,
    statement: &'static str,
) -> Result<(), SavepointError> {
    if sessions.transaction_state(session_id) == TransactionState::Idle {
        return Err(SavepointError::NoActiveTransaction { statement });
    }
    Ok(())
}

/// Reject SAVEPOINT / RELEASE outside a usable transaction block.
///
/// An aborted block refuses both, as PostgreSQL does.
fn require_usable_txn(
    sessions: &SessionStore,
    session_id: SessionId,
    statement: &'static str,
) -> Result<(), SavepointError> {
    match sessions.transaction_state(session_id) {
        TransactionState::Idle => Err(SavepointError::NoActiveTransaction { statement }),
        TransactionState::Failed => Err(SavepointError::TransactionAborted),
        TransactionState::InBlock => Ok(()),
    }
}

/// Dispatch a savepoint overlay meta-op to a specific vShard's leader core.
async fn dispatch_overlay_savepoint(
    tenant_id: TenantId,
    vshard_id: VShardId,
    txn_id: crate::types::TxnId,
    dp: &impl TxnDataPlane,
    op: MetaOp,
) -> Result<(), SavepointError> {
    let task = PhysicalTask {
        tenant_id,
        vshard_id,
        database_id: crate::types::DatabaseId::DEFAULT,
        plan: PhysicalPlan::Meta(op),
        post_set_op: PostSetOp::None,
        txn_id: Some(txn_id),
    };
    // Savepoint overlay meta-ops are not writes — no WAL record, no version.
    let response = match dp.shared_state() {
        Some(state) => super::leader_forward::dispatch_overlay_meta_op(state, dp, task).await,
        None => dp.dispatch_no_wal(task).await,
    }
    .map_err(|e| SavepointError::OverlayDispatch {
        message: format!("savepoint overlay meta-op on vShard {vshard_id:?} failed: {e}"),
    })?;
    if response.status == crate::bridge::envelope::Status::Error {
        let reason = response.error_code.as_deref().map_or_else(
            || "unknown Data-Plane error".to_string(),
            |code| format!("{code:?}"),
        );
        return Err(SavepointError::OverlayDispatch {
            message: format!("savepoint overlay meta-op on vShard {vshard_id:?} failed: {reason}"),
        });
    }
    Ok(())
}

/// Handle SAVEPOINT `<name>`.
///
/// Mints the savepoint's id and sends the mark through EVERY vShard the
/// transaction has staged writes to. Each core records its value/TTL,
/// graph, and array overlay positions under the id, so a later ROLLBACK TO
/// rewinds every staged overlay to exactly here. With no vShard staged yet
/// no core records anything. A failed mark aborts the block: a savepoint
/// that a core did not record cannot rewind correctly.
pub async fn run_savepoint(
    sessions: &SessionStore,
    session_id: SessionId,
    tenant_id: TenantId,
    dp: &impl TxnDataPlane,
    name: &str,
) -> Result<(), SavepointError> {
    require_usable_txn(sessions, session_id, SAVEPOINT)?;
    let savepoint = NEXT_OVERLAY_SAVEPOINT.fetch_add(1, Ordering::Relaxed);
    let (txn_id, vshards) = sessions.txn_identity(session_id);
    if let Some(txn_id) = txn_id {
        for vshard_id in vshards {
            dispatch_overlay_savepoint(
                tenant_id,
                vshard_id,
                txn_id,
                dp,
                MetaOp::MarkSavepoint { txn_id, savepoint },
            )
            .await
            .inspect_err(|_| sessions.fail_transaction(session_id))?;
        }
    }
    sessions.create_savepoint(
        session_id,
        name.to_string(),
        savepoint,
        super::ddl_buffer::buffer_len(),
    );
    Ok(())
}

/// Handle RELEASE SAVEPOINT `<name>`.
///
/// RELEASE only pops the Control-Plane savepoint stack; the overlay journal
/// entries are retained (they merge into the enclosing scope), so no
/// Data-Plane meta-op is dispatched.
pub fn run_release_savepoint(
    sessions: &SessionStore,
    session_id: SessionId,
    name: &str,
) -> Result<(), SavepointError> {
    require_usable_txn(sessions, session_id, RELEASE_SAVEPOINT)?;
    sessions
        .release_savepoint(session_id, name)
        .map_err(SavepointError::Store)
}

/// Handle ROLLBACK TO SAVEPOINT `<name>`.
///
/// Truncates the write buffer to the saved position and sends the rewind
/// through every vShard the transaction has staged to. The current staged
/// set is a superset of the savepoint's: writes can stage to new vShards
/// after it. Each core rewinds its overlays to the positions it recorded
/// under the savepoint's id. A core with no record hosted no staged vShard
/// at the savepoint, so it drops all its staged writes. Several vShards on
/// one core rewind that core to the same record. A failed rewind aborts
/// the block: its staged state no longer matches the truncated write
/// buffer, so only ROLLBACK can end it.
pub async fn run_rollback_to_savepoint(
    sessions: &SessionStore,
    session_id: SessionId,
    tenant_id: TenantId,
    dp: &impl TxnDataPlane,
    name: &str,
) -> Result<(), SavepointError> {
    require_active_txn(sessions, session_id, ROLLBACK_TO_SAVEPOINT)?;
    let rewind = sessions
        .rollback_to_savepoint(session_id, name)
        .map_err(SavepointError::Store)?;
    super::ddl_buffer::truncate(rewind.ddl_buffer_len);
    let savepoint = rewind.overlay_savepoint;
    let (txn_id, vshards) = sessions.txn_identity(session_id);
    if let Some(txn_id) = txn_id {
        for vshard_id in vshards {
            dispatch_overlay_savepoint(
                tenant_id,
                vshard_id,
                txn_id,
                dp,
                MetaOp::RollbackToSavepoint { txn_id, savepoint },
            )
            .await
            .inspect_err(|_| sessions.fail_transaction(session_id))?;
        }
    }
    Ok(())
}

/// A parsed deferred COMMIT OFFSET / COMMIT OFFSETS command.
pub enum DeferredOffsetCmd {
    /// `COMMIT OFFSET PARTITION <p> AT <epoch>:<index>:<sequence> ON <stream> CONSUMER GROUP <name>`.
    Single {
        stream: String,
        group: String,
        partition_id: u32,
        offset: CdcOffset,
    },
    /// `COMMIT OFFSETS ON <stream> CONSUMER GROUP <name>` — the caller resolves
    /// the latest LSN per partition from the CDC buffer.
    Batch { stream: String, group: String },
}

/// A `COMMIT OFFSET` statement whose partition or offset does not parse.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DeferredOffsetError {
    #[error("invalid partition: '{0}'")]
    InvalidPartition(String),
    #[error(transparent)]
    InvalidOffset(#[from] crate::event::cdc::offset::ParseCdcOffsetError),
}

impl From<DeferredOffsetError> for crate::Error {
    fn from(error: DeferredOffsetError) -> Self {
        Self::BadRequest {
            detail: error.to_string(),
        }
    }
}

/// Parse a `COMMIT OFFSET` / `COMMIT OFFSETS` statement into a neutral command.
///
/// Returns `Ok(None)` when `sql` is not a deferred-offset commit. `upper` is
/// the caller's uppercased form of `sql`, passed in to avoid re-allocating it.
/// An `<epoch>:<index>` token acknowledges every event of that write.
pub fn parse_deferred_offset(
    sql: &str,
    upper: &str,
) -> Result<Option<DeferredOffsetCmd>, DeferredOffsetError> {
    if !(upper.starts_with("COMMIT OFFSET ") || upper.starts_with("COMMIT OFFSETS ")) {
        return Ok(None);
    }
    let parts: Vec<&str> = sql.split_whitespace().collect();

    // Single-partition: COMMIT OFFSET PARTITION <p> AT <offset> ON <stream> CONSUMER GROUP <name>
    if parts.len() >= 11
        && parts[2].eq_ignore_ascii_case("PARTITION")
        && parts[4].eq_ignore_ascii_case("AT")
        && parts[6].eq_ignore_ascii_case("ON")
    {
        let partition_id: u32 = parts[3]
            .parse()
            .map_err(|_| DeferredOffsetError::InvalidPartition(parts[3].to_owned()))?;
        let offset: CdcOffset = parts[5].parse()?;
        return Ok(Some(DeferredOffsetCmd::Single {
            stream: parts[7].to_lowercase(),
            group: parts[10].to_lowercase(),
            partition_id,
            offset,
        }));
    }

    // Batch: COMMIT OFFSETS ON <stream> CONSUMER GROUP <name>
    if parts.len() >= 7
        && parts[1].eq_ignore_ascii_case("OFFSETS")
        && parts[2].eq_ignore_ascii_case("ON")
    {
        return Ok(Some(DeferredOffsetCmd::Batch {
            stream: parts[3].to_lowercase(),
            group: parts[6].to_lowercase(),
        }));
    }

    Ok(None)
}

#[cfg(test)]
#[path = "savepoint_ops_tests.rs"]
mod tests;
