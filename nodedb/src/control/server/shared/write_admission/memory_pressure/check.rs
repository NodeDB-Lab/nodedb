// SPDX-License-Identifier: BUSL-1.1

//! Entry points and catalog engine resolution for Gate 1 pre-propose checks.
//!
//! Rejects growing writes when any target engine is at [`PressureLevel::Emergency`]
//! before allocating WAL records or entering Raft/Calvin consensus, while always
//! admitting reads, deletes, truncates, drops, purges, `DocumentOp::Register`,
//! follower replays, and restores.

use nodedb_mem::{EngineId, PressureLevel};
use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_types::{CollectionKey, DatabaseId, TenantId};

use crate::control::state::SharedState;
use crate::control::wal_replication::ReplicatedEntry;
use crate::event::EventSource;

use super::entries::entry_pressure_engines;
use super::plans::plan_pressure_engines;

/// Refuse `plan` before WAL append or admission when a target engine is at
/// [`PressureLevel::Emergency`]. Non-growing ops and exempt sources always pass.
pub(crate) fn check_plan_memory_pressure(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    source: EventSource,
    plan: &PhysicalPlan,
) -> crate::Result<()> {
    if !source_is_gated(source) {
        return Ok(());
    }
    let mut engines = Vec::with_capacity(4);
    plan_pressure_engines(state, database_id, tenant_id, plan, &mut engines)?;
    check_tenant_budget(state, database_id, tenant_id, &engines)?;
    check_engines(state, &engines)
}

/// Refuse a `ReplicatedEntry` before Raft proposal or leader admission when any
/// target engine is at [`PressureLevel::Emergency`]. Follower/mirror/restore
/// replays and non-growing writes always pass.
pub(crate) fn check_entry_memory_pressure(
    state: &SharedState,
    entry: &ReplicatedEntry,
) -> crate::Result<()> {
    if entry.mirror.is_some() || !source_is_gated(EventSource::from(entry.event_source)) {
        return Ok(());
    }
    let mut engines = Vec::with_capacity(4);
    entry_pressure_engines(state, entry, &mut engines)?;
    check_tenant_budget(
        state,
        DatabaseId::new(entry.database_id),
        TenantId::new(entry.tenant_id),
        &engines,
    )?;
    check_engines(state, &engines)
}

fn check_tenant_budget(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    engines: &[EngineId],
) -> crate::Result<()> {
    let Some(&engine) = engines.first() else {
        return Ok(());
    };
    if state
        .governor
        .is_tenant_over_budget(database_id, tenant_id, 0)
    {
        if let Some(m) = &state.system_metrics {
            m.record_backpressure_emergency(&engine.to_string());
        }
        return Err(crate::Error::Backpressure { engine });
    }
    Ok(())
}

pub(super) fn source_is_gated(source: EventSource) -> bool {
    !matches!(source, EventSource::RaftFollower | EventSource::Restore)
}

fn check_engines(state: &SharedState, engines: &[EngineId]) -> crate::Result<()> {
    for &engine in engines {
        if state.governor.engine_pressure(engine) == PressureLevel::Emergency {
            if let Some(ref m) = state.system_metrics {
                m.record_backpressure_emergency(&engine.to_string());
            }
            return Err(crate::Error::Backpressure { engine });
        }
    }
    Ok(())
}

pub(super) fn push_unique(out: &mut Vec<EngineId>, engine: EngineId) {
    if !out.contains(&engine) {
        out.push(engine);
    }
}

pub(super) fn push_doc_collection_engines(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    collection: &str,
    out: &mut Vec<EngineId>,
) -> crate::Result<()> {
    let set = state.config_pins.collection_engines(
        state.credentials.catalog(),
        database_id,
        tenant_id,
        collection,
    )?;
    set.push_document_engines(out);
    Ok(())
}

pub(super) fn push_columnar_collection_engines(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    collection: &str,
    out: &mut Vec<EngineId>,
) -> crate::Result<()> {
    let set = state.config_pins.collection_engines(
        state.credentials.catalog(),
        database_id,
        tenant_id,
        collection,
    )?;
    set.push_columnar_engines(out);
    Ok(())
}

pub(super) fn push_crdt_collection_engines(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    collection: &str,
    out: &mut Vec<EngineId>,
) -> crate::Result<()> {
    let set = state.config_pins.collection_engines(
        state.credentials.catalog(),
        database_id,
        tenant_id,
        collection,
    )?;
    set.push_crdt_engines(out);
    Ok(())
}

pub(super) fn is_cataloged_array(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    relation: &str,
) -> bool {
    let Ok(key) = CollectionKey::from_relation_name(database_id, relation) else {
        return false;
    };
    state
        .array_catalog
        .read()
        .map(|cat| {
            cat.lookup_by_name_in_database(tenant_id, database_id, key.name())
                .is_some()
        })
        .unwrap_or(false)
}

#[cfg(test)]
#[path = "memory_pressure_tests.rs"]
mod tests;
