// SPDX-License-Identifier: BUSL-1.1

//! Per-group hysteresis state machine for alert rules.
//!
//! Prevents flapping: a brief dip below threshold doesn't clear an active alert,
//! and a brief spike above threshold doesn't fire a cleared alert.
//!
//! State machine per (database_id, tenant_id, alert_name, group_key):
//! - Condition true  → increment consecutive_fire, reset consecutive_recover
//! - consecutive_fire >= fire_after AND Cleared → FIRE, set Active
//! - Condition false → increment consecutive_recover, reset consecutive_fire
//! - consecutive_recover >= recover_after AND Active → CLEAR, set Cleared

use std::collections::HashMap;
use std::sync::RwLock;

use super::group_key::AlertGroupKey;
use super::types::AlertStatus;

/// State key: database, tenant, alert name, typed group key.
type StateKey = (u64, u64, String, AlertGroupKey);

/// Per-group alert state.
#[derive(Debug, Clone)]
pub struct AlertGroupState {
    /// Current alert status.
    pub status: AlertStatus,
    /// Consecutive evaluation windows where condition was true.
    pub consecutive_fire: u32,
    /// Consecutive evaluation windows where condition was false.
    pub consecutive_recover: u32,
    /// Timestamp (ms) when the alert last transitioned to Active.
    pub fired_at: Option<u64>,
    /// Timestamp (ms) when the alert last transitioned to Cleared.
    pub cleared_at: Option<u64>,
    /// Last evaluated aggregate value.
    pub last_value: Option<f64>,
}

impl AlertGroupState {
    fn new() -> Self {
        Self {
            status: AlertStatus::Cleared,
            consecutive_fire: 0,
            consecutive_recover: 0,
            fired_at: None,
            cleared_at: None,
            last_value: None,
        }
    }
}

/// Result of evaluating one group's condition against hysteresis.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HysteresisTransition {
    /// No state change.
    NoChange,
    /// Transitioned from Cleared → Active (fire notification).
    Fired,
    /// Transitioned from Active → Cleared (recovery notification).
    Recovered,
}

/// Parameters for [`HysteresisManager::evaluate`].
#[derive(Debug, Clone, Copy)]
pub struct EvaluateParams<'a> {
    /// Owning database of the alert rule. Scopes the state key.
    pub database_id: u64,
    /// Tenant scope for the alert's state key.
    pub tenant_id: u64,
    /// Alert rule name.
    pub alert_name: &'a str,
    /// Typed group key (e.g. a device/series identifier) within the alert.
    pub group_key: &'a AlertGroupKey,
    /// Whether the alert condition evaluated true this window.
    pub condition_met: bool,
    /// The aggregate value that was evaluated.
    pub value: f64,
    /// Consecutive true windows required before firing.
    pub fire_after: u32,
    /// Consecutive false windows required before recovering.
    pub recover_after: u32,
    /// Timestamp (ms) of this evaluation.
    pub now_ms: u64,
}

/// Manages per-(alert, group) hysteresis state.
///
/// Thread-safe for access from the eval loop. State is in-memory only
/// (crash recovery: re-evaluate from data on startup, alerts re-converge
/// within fire_after windows).
pub struct HysteresisManager {
    /// Per-alert-group hysteresis state.
    states: RwLock<HashMap<StateKey, AlertGroupState>>,
}

impl HysteresisManager {
    pub fn new() -> Self {
        Self {
            states: RwLock::new(HashMap::new()),
        }
    }

    /// Evaluate a condition result for a group and return any state transition.
    pub fn evaluate(&self, params: EvaluateParams<'_>) -> HysteresisTransition {
        let EvaluateParams {
            database_id,
            tenant_id,
            alert_name,
            group_key,
            condition_met,
            value,
            fire_after,
            recover_after,
            now_ms,
        } = params;

        let key = (
            database_id,
            tenant_id,
            alert_name.to_string(),
            group_key.clone(),
        );
        let mut states = self.states.write().unwrap_or_else(|p| p.into_inner());
        let state = states.entry(key).or_insert_with(AlertGroupState::new);
        state.last_value = Some(value);

        if condition_met {
            state.consecutive_fire += 1;
            state.consecutive_recover = 0;

            if state.consecutive_fire >= fire_after && state.status == AlertStatus::Cleared {
                state.status = AlertStatus::Active;
                state.fired_at = Some(now_ms);
                return HysteresisTransition::Fired;
            }
        } else {
            state.consecutive_recover += 1;
            state.consecutive_fire = 0;

            if state.consecutive_recover >= recover_after && state.status == AlertStatus::Active {
                state.status = AlertStatus::Cleared;
                state.cleared_at = Some(now_ms);
                return HysteresisTransition::Recovered;
            }
        }

        HysteresisTransition::NoChange
    }

    /// Get the current state for a specific group.
    pub fn get_state(
        &self,
        database_id: u64,
        tenant_id: u64,
        alert_name: &str,
        group_key: &AlertGroupKey,
    ) -> Option<AlertGroupState> {
        let key = (
            database_id,
            tenant_id,
            alert_name.to_string(),
            group_key.clone(),
        );
        self.states
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(&key)
            .cloned()
    }

    /// List all group states for an alert (for SHOW ALERT STATUS).
    pub fn list_states(
        &self,
        database_id: u64,
        tenant_id: u64,
        alert_name: &str,
    ) -> Vec<(AlertGroupKey, AlertGroupState)> {
        self.states
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter(|((d, t, a, _), _)| {
                *d == database_id && *t == tenant_id && a.as_str() == alert_name
            })
            .map(|((_, _, _, g), s)| (g.clone(), s.clone()))
            .collect()
    }

    /// Remove all state for an alert (on DROP ALERT).
    pub fn remove_alert(&self, database_id: u64, tenant_id: u64, alert_name: &str) {
        let mut states = self.states.write().unwrap_or_else(|p| p.into_inner());
        states.retain(|(d, t, a, _), _| {
            !(*d == database_id && *t == tenant_id && a.as_str() == alert_name)
        });
    }
}

impl Default for HysteresisManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[path = "hysteresis_tests.rs"]
mod tests;
