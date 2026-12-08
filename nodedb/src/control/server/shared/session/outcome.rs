// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral transaction commit outcome + the single Data-Plane
//! dispatch seam the neutral orchestrator drives.
//!
//! Both pgwire and native build a [`TxnDataPlane`] over their own dispatch
//! path and hand it to [`run_commit`](super::commit::run_commit) /
//! [`run_rollback`](super::lifecycle::run_rollback) /
//! [`run_savepoint`](super::savepoint_ops::run_savepoint); the orchestrator
//! never references a transport type. Each transport maps the returned
//! [`CommitOutcome`] (and [`AbortReason`]) into its own wire response.

use std::future::Future;
use std::pin::Pin;

use crate::bridge::envelope::{ErrorCode, Response};
use nodedb_physical::physical_task::PhysicalTask;

/// Terminal outcome of a COMMIT driven through the neutral orchestrator.
pub enum CommitOutcome {
    /// The transaction committed: every durable batch flushed, side effects
    /// (offsets, GAP_FREE finalize, DDL propose, cursor/notify flush) fired.
    Committed,
    /// The block was aborted, so COMMIT ran the ROLLBACK sequence instead.
    /// Each transport answers the `ROLLBACK` tag, as PostgreSQL does.
    RolledBack,
    /// The transaction aborted before durable commit. Carries enough to let
    /// each transport reconstruct the exact wire error.
    Aborted { reason: AbortReason },
}

/// Why a COMMIT aborted. Each variant carries enough context for a transport
/// adapter to reproduce the SQLSTATE (and, where the payload allows, the
/// message) the pre-extraction path emitted.
pub enum AbortReason {
    /// Serialization conflict: a committed version of something the
    /// transaction read or writes has an ordinal above its snapshot. Every
    /// protocol answers `40001` serialization failure.
    Serialization,
    /// A durable transaction batch dispatched successfully but the Data Plane
    /// reported a logical failure (`Status::Error`). `code` is the response's
    /// `error_code`, mapped to SQLSTATE via `error_code_to_sqlstate`.
    BatchRejected { code: Option<ErrorCode> },
    /// A Calvin coordinator channel closed (deadline-driven cancel). → `57014`.
    CalvinCancelled,
    /// Timed out awaiting a Calvin sequencer assignment or completion. → `57014`.
    CalvinTimeout,
    /// A dispatch call returned a hard error (batch dispatch `Err`, sequencer
    /// unavailable, WAL append/serialize failure, or an unexpected Calvin
    /// outcome). Adapters map the carried error per their existing rules.
    Dispatch(crate::Error),
    /// A collection this transaction's buffered writes were planned against
    /// has been altered since the statement that buffered them. The
    /// transaction is retryable as a whole. → `40001`.
    SchemaChanged { detail: String },
    /// Proposing the buffered DDL batch to the metadata Raft group failed.
    /// Adapters render the carried error with its own SQLSTATE.
    DdlPropose(crate::Error),
}

/// The one Data-Plane dispatch seam the neutral transaction orchestrator uses.
///
/// A transport implements this over its own no-WAL dispatch path (pgwire keeps
/// its materialize-freeze gate; native routes through the gateway-or-SPSC
/// branch). `dispatch_no_wal` runs a single already-built [`PhysicalTask`] and
/// returns the neutral [`Response`], exactly as the transport's own single-task
/// dispatch does.
///
/// The returned future is boxed: the orchestrator awaits it inside the deeply
/// nested listener request pipeline, and a boxed (type-erased) future keeps that
/// async type-layout depth bounded rather than compounding per transport impl.
pub trait TxnDataPlane {
    /// Dispatch one task to the Data Plane without a per-task WAL append.
    /// The task carries no WAL record: the caller owns the transaction's
    /// durability.
    fn dispatch_no_wal<'a>(
        &'a self,
        task: PhysicalTask,
    ) -> Pin<Box<dyn Future<Output = crate::Result<Response>> + Send + 'a>>;

    /// The source the transaction's committed writes carry into the Event
    /// Plane, on every replica that applies them.
    fn event_source(&self) -> crate::event::EventSource;

    /// The cross-shard request this transaction applies, written into its
    /// redo record so the dedup key commits with the writes. `None` for every
    /// transaction but a cross-shard receiver's.
    fn applied_key(&self) -> Option<crate::wal::CrossShardAppliedKey> {
        None
    }

    /// The vShard the cross-shard request addresses. A commit that spans
    /// vShards writes [`Self::applied_key`] into this vShard's redo record.
    fn applied_key_vshard(&self) -> Option<u32> {
        None
    }

    /// Control-Plane shared state for leader-aware routing of overlay
    /// meta-operations (drop, savepoint mark/rewind). `None` in unit test
    /// stubs without shared state.
    fn shared_state(&self) -> Option<&crate::control::state::SharedState> {
        None
    }
}
