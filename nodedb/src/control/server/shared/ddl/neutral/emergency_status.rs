// SPDX-License-Identifier: BUSL-1.1

//! `SHOW EMERGENCY` and the break-glass release of a lockdown.
//!
//! ```sql
//! SHOW EMERGENCY
//! ```
//!
//! `SHOW EMERGENCY` reports the lockdown state, the configured modes and the
//! warnings an operator needs before an incident. The break-glass release
//! lifts a lockdown on the node it runs on. It does not need quorum.

use std::time::Duration;

use serde_json::{Map, Value as JsonValue};

use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::security::emergency_latch::census;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::{ColumnSpec, DdlColType, ShapedRows};
use crate::control::state::SharedState;

use super::super::result::{DdlError, DdlResult};
use super::replicate::propose_and_apply_async;

/// How long a break-glass release waits for the cluster to take the clear.
const REPLICATION_WAIT: Duration = Duration::from_secs(5);

const SHOW_EMERGENCY_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("item", DdlColType::Text),
    ColumnSpec::new("value", DdlColType::Text),
];

/// SHOW EMERGENCY
pub fn show_emergency(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(DdlError::new(
            "42501",
            "permission denied: requires superuser",
        ));
    }
    let rows: Vec<Map<String, JsonValue>> = emergency_items(state)
        .into_iter()
        .map(|(item, value)| {
            let mut row = Map::new();
            row.insert("item".into(), JsonValue::String(item.to_string()));
            row.insert("value".into(), JsonValue::String(value));
            row
        })
        .collect();
    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(
        ColumnSpec::names(SHOW_EMERGENCY_COLUMNS),
        rows,
    ))])
}

/// The `(item, value)` pairs of `SHOW EMERGENCY`.
fn emergency_items(state: &SharedState) -> Vec<(&'static str, String)> {
    let emergency = &state.emergency;
    let mut items = Vec::new();
    match emergency.lockdown_info() {
        Some(info) => {
            items.push(("state", "locked".to_string()));
            items.push(("reason", info.reason));
            items.push((
                "mode",
                if info.persistent {
                    "persist"
                } else {
                    "transient"
                }
                .to_string(),
            ));
            items.push(("set_by", info.set_by));
            items.push(("set_at_ms", info.set_at_ms.to_string()));
        }
        None => items.push(("state", "open".to_string())),
    }
    items.push((
        "default_mode",
        if emergency.default_persist() {
            "persist"
        } else {
            "transient"
        }
        .to_string(),
    ));
    items.push((
        "break_glass",
        if emergency.break_glass().is_configured() {
            format!(
                "on, {} allowed peer block(s)",
                emergency.break_glass().allow_list_len()
            )
        } else {
            "off".to_string()
        },
    ));
    items.push(("two_party_for", emergency.two_party_operations().join(", ")));
    push_latch_items(state, &mut items);
    if emergency.boot_override() {
        items.push((
            "warning",
            "this boot ignored the stored lockdown (NODEDB_EMERGENCY_IGNORE_LOCKDOWN=1)"
                .to_string(),
        ));
    }
    items
}

/// The superusers, the latches, the recovery key and their warnings.
fn push_latch_items(state: &SharedState, items: &mut Vec<(&'static str, String)>) {
    let emergency = &state.emergency;
    let cfg = emergency.settings();
    let census = census(state);
    items.push((
        "eligible_superusers",
        format!("{} ({})", census.eligible.len(), census.eligible.join(", ")),
    ));
    items.push((
        "two_person_mode",
        if emergency.two_person_enrolled() {
            "on"
        } else {
            "off"
        }
        .to_string(),
    ));
    items.push((
        "require_two_superusers",
        cfg.require_two_superusers.to_string(),
    ));
    items.push((
        "unlock_requires",
        match cfg.unlock_requires {
            crate::config::server::UnlockRequires::Superuser => "superuser",
            crate::config::server::UnlockRequires::SuperuserAndRecoveryKey => {
                "superuser+recovery_key"
            }
        }
        .to_string(),
    ));
    items.push((
        "recovery_allow_from",
        if cfg.recovery_allow_from.is_empty() {
            "any source".to_string()
        } else {
            cfg.recovery_allow_from.join(", ")
        },
    ));
    items.push((
        "recovery_key",
        match state.credentials.catalog().load_recovery_key() {
            Ok(Some(row)) => format!("set by {} at {} ms", row.set_by, row.set_at_ms),
            Ok(None) => "not set".to_string(),
            Err(_) => "unreadable".to_string(),
        },
    ));
    if census.eligible.len() < 2 {
        items.push((
            "warning",
            format!(
                "only {} eligible superuser(s): a lockdown runs with one superuser",
                census.eligible.len()
            ),
        ));
    }
    if cfg.require_two_superusers && !emergency.two_person_enrolled() {
        items.push((
            "warning",
            format!(
                "tick set, only {} eligible superuser(s), two-person mode inactive",
                census.eligible.len()
            ),
        ));
    }
    for (name, eligible_at) in &census.pending {
        items.push((
            "warning",
            format!("pending superuser '{name}', eligible at {eligible_at} (Unix seconds)"),
        ));
    }
}

/// What a break-glass release did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BreakGlassRelease {
    /// A lockdown was in force on this node.
    pub was_locked: bool,
    /// The clear reached the cluster. `false` means other nodes need the same
    /// call, or a later `EMERGENCY UNLOCK` once quorum returns.
    pub replicated: bool,
}

/// Lift the lockdown on this node. The local state clears first, so the
/// release works with no quorum. A persisted lockdown also clears this node's
/// catalog row, then asks the cluster to clear its copies for up to five
/// seconds.
pub async fn release_by_break_glass(state: &SharedState, peer: &str) -> BreakGlassRelease {
    // The stored row decides, not the in-memory state: a transient re-issue or
    // a one-boot override leaves the row behind it.
    let stored = super::emergency_ddl::lockdown_row_stored(state);
    let was_locked = state.emergency.lockdown_info().is_some() || stored;
    state.emergency.unlock();
    let mut replicated = !stored;
    if stored {
        if let Err(error) = state.credentials.catalog().clear_emergency_lockdown() {
            tracing::error!(error = %error, "break-glass could not clear the local lockdown row");
        }
        replicated = matches!(
            tokio::time::timeout(
                REPLICATION_WAIT,
                propose_and_apply_async(state, &CatalogEntry::ClearEmergencyLockdown),
            )
            .await,
            Ok(Ok(()))
        );
    }
    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        None,
        "break-glass",
        &format!(
            "EMERGENCY UNLOCK by break-glass from {peer} (was_locked: {was_locked}, replicated: {replicated})"
        ),
    );
    BreakGlassRelease {
        was_locked,
        replicated,
    }
}

/// Record a refused break-glass attempt. The key is never logged.
pub fn audit_break_glass_refusal(state: &SharedState, peer: &str, reason: &str) {
    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        None,
        "break-glass",
        &format!("break-glass unlock refused from {peer}: {reason}"),
    );
}
