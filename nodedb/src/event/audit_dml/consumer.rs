// SPDX-License-Identifier: BUSL-1.1

//! Event Plane DML audit consumer.
//!
//! Called once per delivered `WriteEvent` by `consumer::pipeline`. Records a
//! `DmlAudit` entry in the Control Plane audit log when:
//!
//! 1. The event source is `User` (not Trigger / RaftFollower / CrdtSync /
//!    Deferred — those are infrastructure writes, not user-initiated DML).
//! 2. The write op is a data-modifying operation (Insert / Update / Delete /
//!    BulkInsert / BulkDelete).
//! 3. The event's collection maps to a database with `AuditDmlMode::Writes`
//!    or `AuditDmlMode::All`.
//!
//! The control plane `AuditDmlCache` and `CollectionToDatabase` reverse map
//! are consulted from the `SharedState` (both are `Send + Sync`).
//!
//! The function is synchronous and does no storage I/O.
//! It returns the record to write, and the pipeline hands the batch to the Control Plane recorder.
//! See [`super::hold::hold_audits`].

use std::sync::Arc;

use nodedb_types::AuditDmlMode;

use crate::control::security::audit::PendingAudit;
use crate::control::state::SharedState;
use crate::event::types::{EventSource, WriteEvent, WriteOp};

/// The DML audit record `event` needs, if the database's `AuditDmlMode` requires one.
///
/// Silently skips on any miss (unknown collection → unknown database →
/// mode is `None`) — the fail-open default keeps DML unblocked when the
/// cache is cold at startup.
///
/// `key` names the event across a restart. An event the durable audit log
/// already records under its key is not audited again, and a new row carries
/// the key in its detail.
pub fn audit_dml_event(
    event: &WriteEvent,
    state: &Arc<SharedState>,
    key: Option<&crate::event::sink_ledger::SinkEventKey>,
) -> Option<PendingAudit> {
    // Only User-sourced writes are subject to DML auditing.
    match event.source {
        EventSource::User | EventSource::ImplicitClient => {}
        // A restored row is not client DML. The RESTORE statement itself is
        // the audited action.
        EventSource::Trigger
        | EventSource::RaftFollower
        | EventSource::CrdtSync
        | EventSource::Deferred
        | EventSource::Restore
        | EventSource::InternalSink => return None,
    }

    // Only data-modifying ops (not Heartbeat or Publish).
    match event.op {
        WriteOp::Insert
        | WriteOp::Update
        | WriteOp::Delete
        | WriteOp::BulkInsert { .. }
        | WriteOp::BulkDelete { .. } => {}
        WriteOp::Heartbeat | WriteOp::Publish => return None,
    }

    // The Data Plane propagates the request database with every write; do not
    // reverse-map by collection because a tenant may use the same name in more
    // than one database.
    let db_id = event.database_id;

    // Check the per-database audit mode.
    let mode = state.audit_dml_cache.get(db_id);
    match mode {
        AuditDmlMode::None => return None,
        AuditDmlMode::Writes | AuditDmlMode::All => {}
    }

    if let Some(key) = key
        && state
            .sink_ledgers
            .get()
            .is_some_and(|ledgers| ledgers.audited.contains(key))
    {
        return None;
    }

    // Build a compact detail string: op collection:row_id, then the key.
    let mut detail = format!(
        "{} {}:{} lsn={}",
        event.op,
        event.collection,
        event.row_id,
        event.lsn.as_u64(),
    );
    if let Some(key) = key {
        detail.push_str(&crate::event::sink_ledger::audit::detail_suffix(key));
    }

    let source = event.user_id.as_deref().unwrap_or("unknown").to_string();

    Some(PendingAudit {
        event: crate::control::security::audit::AuditEvent::DmlAudit,
        tenant_id: Some(event.tenant_id),
        database_id: Some(db_id),
        source,
        detail,
    })
}

#[cfg(test)]
#[path = "consumer_tests.rs"]
mod tests;
