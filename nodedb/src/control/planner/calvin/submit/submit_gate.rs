// SPDX-License-Identifier: BUSL-1.1

//! The write gates of a cross-shard Calvin submit: the mirror check and the
//! storage quota.
//!
//! A sequenced transaction applies through a Calvin redo entry, which the
//! leader proposal gate exempts. The submit is the one place the whole
//! transaction's plans are in hand. Both coordinator entry points call this:
//! the submit that awaits completion and the OLLP submit that returns the
//! assignment. The sequencer leader's hooks take what a coordinator admitted.

use nodedb_cluster::calvin::types::TxClass;

use crate::control::server::shared::write_admission::{
    check_mirror_writable, check_plan_memory_pressure, check_storage_quota, check_wal_writable,
    plan_adds_storage,
};
use crate::control::state::SharedState;
use crate::event::EventSource;

/// Refuse `tx_class` when its database is a mirror that is not promoted, or
/// when it adds bytes to a database or tenant at its storage limit, or when any
/// target engine is under Emergency memory pressure. A class
/// already split into parts passed the gates at its coordinator.
pub(super) fn admit_submit(state: &SharedState, tx_class: &TxClass) -> crate::Result<()> {
    // Code `0` is the client default.
    let source = EventSource::from_wal_code(tx_class.event_source).unwrap_or(EventSource::User);
    check_mirror_writable(state, tx_class.database_id, source, || Ok(true))?;
    check_wal_writable(state)?;
    if tx_class.is_multi_part() {
        return Ok(());
    }
    let decoded: std::cell::OnceCell<Vec<crate::bridge::envelope::PhysicalPlan>> =
        std::cell::OnceCell::new();
    let decode_plans =
        || -> crate::Result<&[crate::bridge::envelope::PhysicalPlan]> {
            if let Some(plans) = decoded.get() {
                return Ok(plans.as_slice());
            }
            let plans = nodedb_physical::physical_plan::wire::decode_batch(&tx_class.plans)
                .map_err(|e| crate::Error::Serialization {
                    format: "msgpack".into(),
                    detail: format!("calvin submit gate: plan decode: {e}"),
                })?;
            let _ = decoded.set(plans);
            Ok(decoded.get().map_or(&[], Vec::as_slice))
        };
    check_storage_quota(
        state,
        tx_class.database_id,
        tx_class.tenant_id,
        source,
        || Ok(decode_plans()?.iter().any(plan_adds_storage)),
    )?;
    for plan in decode_plans()? {
        check_plan_memory_pressure(
            state,
            tx_class.database_id,
            tx_class.tenant_id,
            source,
            plan,
        )?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "submit_gate_tests.rs"]
mod tests;
