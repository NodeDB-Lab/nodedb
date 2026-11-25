// SPDX-License-Identifier: BUSL-1.1

//! Savepoint control adapters for the native protocol: SAVEPOINT, RELEASE
//! SAVEPOINT, ROLLBACK TO SAVEPOINT — thin shims over the protocol-neutral
//! savepoint orchestrator in `control/server/shared/session/savepoint_ops.rs`.
//!
//! The overlay marker capture/decode and the `SessionStore` savepoint stack
//! live in the neutral core; native receives the name the shared classifier
//! parsed, shares the same
//! Data-Plane dispatch seam as COMMIT/ROLLBACK, and renders the neutral error
//! as a typed native error frame (`25P01` / `25P02` / `3B001` / `XX000`).

use nodedb_types::protocol::NativeResponse;

use crate::control::server::shared::session::savepoint_ops::{self, SavepointError};

use super::transaction::NativeTxnDp;
use super::{DispatchCtx, error_to_native};

/// Map a neutral savepoint error to a native error frame through the typed
/// `crate::Error` it converts into, so the frame carries the SQLSTATE and
/// the numeric code of that error.
fn savepoint_error_to_native(seq: u64, e: SavepointError) -> NativeResponse {
    error_to_native(seq, &crate::Error::from(e))
}

/// Handle `SAVEPOINT name`. `sp_name` is the name the shared classifier
/// parsed: folded to lower case unless quoted.
pub(crate) async fn handle_savepoint(
    ctx: &DispatchCtx<'_>,
    seq: u64,
    sp_name: &str,
) -> NativeResponse {
    let dp = NativeTxnDp { state: ctx.state };
    match savepoint_ops::run_savepoint(
        ctx.sessions,
        ctx.peer_addr.into(),
        ctx.tenant_id(),
        &dp,
        sp_name,
    )
    .await
    {
        Ok(()) => NativeResponse::status_row(seq, "SAVEPOINT"),
        Err(e) => savepoint_error_to_native(seq, e),
    }
}

/// Handle `RELEASE [SAVEPOINT] name`.
pub(crate) fn handle_release_savepoint(
    ctx: &DispatchCtx<'_>,
    seq: u64,
    sp_name: &str,
) -> NativeResponse {
    match savepoint_ops::run_release_savepoint(ctx.sessions, ctx.peer_addr.into(), sp_name) {
        Ok(()) => NativeResponse::status_row(seq, "RELEASE"),
        Err(e) => savepoint_error_to_native(seq, e),
    }
}

/// Handle `ROLLBACK [WORK|TRANSACTION] TO [SAVEPOINT] name`.
pub(crate) async fn handle_rollback_to_savepoint(
    ctx: &DispatchCtx<'_>,
    seq: u64,
    sp_name: &str,
) -> NativeResponse {
    let dp = NativeTxnDp { state: ctx.state };
    match savepoint_ops::run_rollback_to_savepoint(
        ctx.sessions,
        ctx.peer_addr.into(),
        ctx.tenant_id(),
        &dp,
        sp_name,
    )
    .await
    {
        Ok(()) => NativeResponse::status_row(seq, "ROLLBACK"),
        Err(e) => savepoint_error_to_native(seq, e),
    }
}
