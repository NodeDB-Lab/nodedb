// SPDX-License-Identifier: BUSL-1.1

//! Usage metering for the writes a COMMIT replayed from its durable batch.

use nodedb_physical::physical_task::PhysicalTask;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::server::shared::metering::meter_buffered_write;
use crate::control::server::shared::sql::staging_predicates::is_stageable_write;
use crate::control::state::SharedState;

/// A non-stageable write's position in the buffered batch, with the scope its
/// metering charge is billed against.
pub(super) type BufferedWriteScope<'a> = (usize, RequestAuthScope<'a>);

/// Resolve the metering scope of every non-stageable ("Buffered") write in
/// `buffered`. Runs before any durable write so a scope error aborts the
/// COMMIT instead of surfacing after the writes are durable. Returns no
/// scopes when metering is disabled.
pub(super) fn resolve_buffered_write_scopes<'a>(
    state: &'a SharedState,
    identity: &'a AuthenticatedIdentity,
    buffered: &[PhysicalTask],
) -> crate::Result<Vec<BufferedWriteScope<'a>>> {
    let mut scopes = Vec::new();
    if !state.metering_config.enabled {
        return Ok(scopes);
    }
    for (index, task) in buffered.iter().enumerate() {
        if is_stageable_write(&task.plan) {
            continue;
        }
        let scope = RequestAuthScope::builder(identity, state.auth_stores())
            .with_session_database(Some(task.database_id))
            .build()?;
        scopes.push((index, scope));
    }
    Ok(scopes)
}

/// Meter every non-stageable ("Buffered") write in `buffered`, once its
/// COMMIT-time durable replay has already succeeded. `scopes` comes from
/// [`resolve_buffered_write_scopes`].
///
/// Skips any task `is_stageable_write` still classifies as stageable: that
/// task was already metered at STATEMENT time when it staged into the
/// per-transaction overlay (`staging_gate::stage_write`) — it is buffered
/// here too (COMMIT replays every write, staged or not, from the one durable
/// batch), but billing it again here will double-count it. Re-deriving the
/// predicate here, rather than carrying a "was this staged" flag on
/// `PhysicalTask`, keeps this in lockstep with `route_in_tx_write`'s own
/// routing decision by construction — the two can never independently drift.
///
/// Each task metered independently (its own collection/engine, `rows: None`
/// — one unit per write, matching every other door's convention for a
/// dispatch whose response carries no row payload to count).
pub(super) fn meter_committed_buffered_writes(
    state: &SharedState,
    buffered: &[PhysicalTask],
    scopes: &[BufferedWriteScope<'_>],
) {
    for (index, scope) in scopes {
        if let Some(task) = buffered.get(*index) {
            meter_buffered_write(state, scope, &task.plan);
        }
    }
}

#[cfg(test)]
#[path = "metering_tests.rs"]
mod tests;
