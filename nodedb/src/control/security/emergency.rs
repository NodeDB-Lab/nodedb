// SPDX-License-Identifier: BUSL-1.1

//! Emergency & incident response: lockdown, break-glass, bulk suspend, two-party auth.

use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::config::server::{EmergencySettings, LockdownDefaultMode};
use crate::control::security::break_glass::BreakGlassGuard;
use crate::control::security::recovery_key::RecoveryAttempts;

/// Emergency lockdown state.
pub struct EmergencyState {
    /// Whether the system is in lockdown mode.
    locked_down: AtomicBool,
    /// Reason for lockdown (set on EMERGENCY LOCKDOWN).
    lockdown_reason: RwLock<String>,
    /// Who set the lockdown, when, and whether it survives a restart.
    lockdown_info: RwLock<Option<LockdownInfo>>,
    /// The break-glass key check, peer allow list and lockout.
    break_glass: BreakGlassGuard,
    /// The `[emergency]` section this node runs with.
    settings: EmergencySettings,
    /// Whether two-person mode (latch 1) is on.
    two_person_enrolled: AtomicBool,
    two_person_enrolled_at_secs: AtomicU64,
    /// Failed recovery-key tries per user.
    recovery_attempts: RecoveryAttempts,
    /// Whether this boot ignored a stored lockdown.
    boot_override_ms: AtomicU64,
    /// Two-party authorization tracker.
    two_party: TwoPartyTracker,
}

/// Who set the lockdown, when, and whether it is stored in the catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockdownInfo {
    pub reason: String,
    pub set_by: String,
    pub set_at_ms: u64,
    /// `true` when the lockdown is a catalog row and survives a restart.
    pub persistent: bool,
}

/// Two-party authorization: requires two separate admins to approve.
struct TwoPartyTracker {
    /// Operations requiring two-party auth.
    required_operations: Vec<String>,
    /// Pending approvals: operation → (first_approver, timestamp).
    pending: RwLock<std::collections::HashMap<String, (String, u64)>>,
    /// The first approver of the last satisfied approval, per operation.
    satisfied_first: RwLock<std::collections::HashMap<String, String>>,
}

/// Two-party authorization config.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TwoPartyConfig {
    /// Operations requiring two separate admin approvals.
    #[serde(default)]
    pub require_for: Vec<String>,
}

impl Default for TwoPartyConfig {
    fn default() -> Self {
        Self {
            require_for: vec![
                "EMERGENCY LOCKDOWN".into(),
                "IMPERSONATE".into(),
                "DROP TENANT".into(),
            ],
        }
    }
}

impl EmergencyState {
    pub fn new(break_glass_key_path: Option<String>, two_party_config: TwoPartyConfig) -> Self {
        let defaults = EmergencySettings::default();
        Self::assemble(
            BreakGlassGuard::new(
                break_glass_key_path,
                &defaults.break_glass_allow_from,
                defaults.break_glass_max_failures,
            ),
            defaults,
            two_party_config,
        )
    }

    /// State from the `[emergency]` section.
    pub fn from_settings(settings: &EmergencySettings) -> Self {
        Self::assemble(
            BreakGlassGuard::from_settings(settings),
            settings.clone(),
            TwoPartyConfig {
                require_for: settings.two_party_require_for.clone(),
            },
        )
    }

    fn assemble(
        break_glass: BreakGlassGuard,
        settings: EmergencySettings,
        two_party_config: TwoPartyConfig,
    ) -> Self {
        Self {
            locked_down: AtomicBool::new(false),
            lockdown_reason: RwLock::new(String::new()),
            lockdown_info: RwLock::new(None),
            break_glass,
            settings,
            two_person_enrolled: AtomicBool::new(false),
            two_person_enrolled_at_secs: AtomicU64::new(0),
            recovery_attempts: RecoveryAttempts::default(),
            boot_override_ms: AtomicU64::new(0),
            two_party: TwoPartyTracker {
                required_operations: two_party_config.require_for,
                pending: RwLock::new(std::collections::HashMap::new()),
                satisfied_first: RwLock::new(std::collections::HashMap::new()),
            },
        }
    }

    /// The break-glass guard.
    pub fn break_glass(&self) -> &BreakGlassGuard {
        &self.break_glass
    }

    /// Whether `EMERGENCY LOCKDOWN` with no mode persists.
    pub fn default_persist(&self) -> bool {
        self.settings.lockdown_default_mode == LockdownDefaultMode::Persist
    }

    /// The `[emergency]` section this node runs with.
    pub fn settings(&self) -> &EmergencySettings {
        &self.settings
    }

    /// Whether two-person mode (latch 1) is on.
    pub fn two_person_enrolled(&self) -> bool {
        self.two_person_enrolled.load(Ordering::SeqCst)
    }

    /// Turn the in-memory latch on or off. The catalog row is the caller's job.
    pub fn set_two_person_enrolled(&self, on: bool) {
        self.two_person_enrolled.store(on, Ordering::SeqCst);
    }

    /// Unix seconds when this node enrolled in two-person mode. `0` means
    /// unknown: no superuser is exempt from the cooling period.
    pub fn two_person_enrolled_at_secs(&self) -> u64 {
        self.two_person_enrolled_at_secs.load(Ordering::SeqCst)
    }

    /// Record when this node enrolled. The catalog row is the caller's job.
    pub fn set_two_person_enrolled_at_secs(&self, secs: u64) {
        self.two_person_enrolled_at_secs
            .store(secs, Ordering::SeqCst);
    }

    /// The cooling period of a new or promoted superuser, in seconds.
    pub fn cooling_secs(&self) -> u64 {
        u64::from(self.settings.superuser_cooling_hours) * 3600
    }

    /// Failed recovery-key tries per user.
    pub fn recovery_attempts(&self) -> &RecoveryAttempts {
        &self.recovery_attempts
    }

    /// The operations that need two superusers.
    pub fn two_party_operations(&self) -> &[String] {
        &self.two_party.required_operations
    }

    /// Record that this boot ignored a stored lockdown.
    pub fn mark_boot_override(&self) {
        self.boot_override_ms
            .store(now_ms().max(1), Ordering::SeqCst);
    }

    /// Whether this boot ignored a stored lockdown.
    pub fn boot_override(&self) -> bool {
        self.boot_override_ms.load(Ordering::SeqCst) != 0
    }

    /// Whether a stored lockdown set at `set_at_ms` falls under this boot's
    /// override. A lockdown set after the boot is a new decision and applies.
    pub fn boot_override_covers(&self, set_at_ms: u64) -> bool {
        let boot_ms = self.boot_override_ms.load(Ordering::SeqCst);
        boot_ms != 0 && set_at_ms <= boot_ms
    }

    /// The first approver of the approval that `submit_two_party_approval`
    /// satisfied last for `operation`. It is taken once.
    pub fn take_two_party_first_approver(&self, operation: &str) -> Option<String> {
        self.two_party
            .satisfied_first
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&operation.to_uppercase())
    }

    /// Activate a lockdown held in memory on this node only. A restart clears it.
    pub fn lockdown(&self, reason: &str) {
        self.lockdown_by(reason, "");
    }

    /// As [`Self::lockdown`], recording who set it.
    pub fn lockdown_by(&self, reason: &str, set_by: &str) {
        self.activate(LockdownInfo {
            reason: reason.to_string(),
            set_by: set_by.to_string(),
            set_at_ms: now_ms(),
            persistent: false,
        });
    }

    /// Activate the lockdown a catalog row holds. Every node runs this when
    /// the entry applies, and at boot when the row exists.
    pub fn install_persistent(&self, reason: &str, set_by: &str, set_at_ms: u64) {
        self.activate(LockdownInfo {
            reason: reason.to_string(),
            set_by: set_by.to_string(),
            set_at_ms,
            persistent: true,
        });
    }

    /// Bring the lockdown in step with the catalog row after a metadata
    /// snapshot replaced the catalog. A stored row locks the node, no row
    /// lifts a lockdown that came from a row and leaves a transient one. An
    /// unreadable row locks the node. The one-boot override keeps the node
    /// open.
    pub fn reload_from_catalog(&self, catalog: &super::catalog::SystemCatalog) {
        match catalog.load_emergency_lockdown() {
            // The override covers a lockdown set before this boot. One set
            // after it is a new decision.
            Ok(Some(row)) if self.boot_override_covers(row.set_at_ms) => {}
            Ok(Some(row)) => self.install_persistent(&row.reason, &row.set_by, row.set_at_ms),
            Ok(None) if self.boot_override() => {}
            Err(_) if self.boot_override() => {}
            Ok(None) => {
                if self.lockdown_info().is_some_and(|info| info.persistent) {
                    self.unlock();
                }
            }
            Err(error) => {
                tracing::error!(error = %error, "emergency lockdown row is unreadable, locking");
                self.install_persistent("the stored lockdown could not be read", "snapshot", 0);
            }
        }
    }

    fn activate(&self, info: LockdownInfo) {
        self.locked_down.store(true, Ordering::SeqCst);
        let mut r = self
            .lockdown_reason
            .write()
            .unwrap_or_else(|p| p.into_inner());
        *r = info.reason.clone();
        warn!(
            reason = %info.reason,
            persistent = info.persistent,
            "EMERGENCY LOCKDOWN ACTIVATED"
        );
        *self
            .lockdown_info
            .write()
            .unwrap_or_else(|p| p.into_inner()) = Some(info);
    }

    /// The lockdown now in force, or `None`.
    pub fn lockdown_info(&self) -> Option<LockdownInfo> {
        self.lockdown_info
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Deactivate emergency lockdown.
    pub fn unlock(&self) {
        self.locked_down.store(false, Ordering::SeqCst);
        let mut r = self
            .lockdown_reason
            .write()
            .unwrap_or_else(|p| p.into_inner());
        r.clear();
        *self
            .lockdown_info
            .write()
            .unwrap_or_else(|p| p.into_inner()) = None;
        info!("EMERGENCY LOCKDOWN DEACTIVATED");
    }

    /// Check if system is in lockdown.
    pub fn is_locked_down(&self) -> bool {
        self.locked_down.load(Ordering::SeqCst)
    }

    /// Get lockdown reason.
    pub fn lockdown_reason(&self) -> String {
        self.lockdown_reason
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Validate a break-glass key against the key file.
    pub fn validate_break_glass(&self, provided_key: &str) -> bool {
        self.break_glass.key_matches(provided_key)
    }

    /// Check if an operation requires two-party authorization.
    pub fn requires_two_party(&self, operation: &str) -> bool {
        self.two_party
            .required_operations
            .iter()
            .any(|op| operation.to_uppercase().starts_with(&op.to_uppercase()))
    }

    /// Submit first approval for a two-party operation.
    /// Returns `true` if this is the first approval (pending second).
    /// Returns `false` if this is the second approval (operation may proceed).
    pub fn submit_two_party_approval(&self, operation: &str, approver: &str) -> bool {
        let now = now_secs();
        let op_key = operation.to_uppercase();

        let mut pending = self
            .two_party
            .pending
            .write()
            .unwrap_or_else(|p| p.into_inner());

        // Check for existing pending approval.
        if let Some((first_approver, ts)) = pending.get(&op_key).cloned() {
            // Expire after 5 minutes.
            // A clock that stepped back counts as no time passed.
            if now.saturating_sub(ts) > 300 {
                pending.remove(&op_key);
                pending.insert(op_key, (approver.into(), now));
                return true;
            }
            if first_approver == approver {
                return true; // Same person — still pending.
            }
            // Different approver — two-party satisfied.
            pending.remove(&op_key);
            self.two_party
                .satisfied_first
                .write()
                .unwrap_or_else(|p| p.into_inner())
                .insert(op_key.clone(), first_approver.clone());
            info!(
                operation = %operation,
                first = %first_approver,
                second = %approver,
                "two-party authorization satisfied"
            );
            return false; // Proceed.
        }

        // First approval.
        pending.insert(op_key, (approver.into(), now));
        true // Pending second approval.
    }
}

impl Default for EmergencyState {
    fn default() -> Self {
        Self::new(None, TwoPartyConfig::default())
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or_default()
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {

    #[test]
    fn the_boot_override_covers_only_a_lockdown_set_before_the_boot() {
        let state = EmergencyState::default();
        assert!(!state.boot_override_covers(1));
        state.mark_boot_override();
        assert!(state.boot_override_covers(1));
        assert!(!state.boot_override_covers(u64::MAX));
    }

    #[test]
    fn a_satisfied_approval_names_its_first_approver_once() {
        let state = EmergencyState::default();
        assert!(state.submit_two_party_approval("EMERGENCY LOCKDOWN", "a"));
        assert!(!state.submit_two_party_approval("EMERGENCY LOCKDOWN", "b"));
        assert_eq!(
            state
                .take_two_party_first_approver("EMERGENCY LOCKDOWN")
                .as_deref(),
            Some("a")
        );
        assert_eq!(
            state.take_two_party_first_approver("EMERGENCY LOCKDOWN"),
            None
        );
    }
    use super::*;

    #[test]
    fn lockdown_lifecycle() {
        let state = EmergencyState::default();
        assert!(!state.is_locked_down());

        state.lockdown("security incident");
        assert!(state.is_locked_down());
        assert_eq!(state.lockdown_reason(), "security incident");

        state.unlock();
        assert!(!state.is_locked_down());
    }

    #[test]
    fn two_party_auth() {
        let state = EmergencyState::default();

        // First approval — pending.
        assert!(state.submit_two_party_approval("EMERGENCY LOCKDOWN", "admin_alice"));

        // Same person — still pending.
        assert!(state.submit_two_party_approval("EMERGENCY LOCKDOWN", "admin_alice"));

        // Different person — satisfied.
        assert!(!state.submit_two_party_approval("EMERGENCY LOCKDOWN", "admin_bob"));
    }

    #[test]
    fn break_glass_no_file() {
        let state = EmergencyState::default();
        assert!(!state.validate_break_glass("any_key"));
    }

    #[test]
    fn an_approval_stamped_ahead_of_the_clock_does_not_panic() {
        let state = EmergencyState::default();
        // The clock stepped back after the first approval.
        state
            .two_party
            .pending
            .write()
            .unwrap()
            .insert("EMERGENCY UNLOCK".into(), ("a".into(), now_secs() + 3_600));
        assert!(!state.submit_two_party_approval("EMERGENCY UNLOCK", "b"));
    }

    #[test]
    fn requires_two_party_check() {
        let state = EmergencyState::default();
        assert!(state.requires_two_party("EMERGENCY LOCKDOWN REASON 'test'"));
        assert!(state.requires_two_party("IMPERSONATE AUTH USER 'x'"));
        assert!(state.requires_two_party("DROP TENANT 42"));
        assert!(!state.requires_two_party("SELECT * FROM users"));
    }

    #[test]
    fn a_persistent_lockdown_keeps_who_set_it_and_clears_on_unlock() {
        let state = EmergencyState::default();
        state.install_persistent("incident", "root", 99);
        assert!(state.is_locked_down());
        let info = state.lockdown_info().expect("lockdown info");
        assert!(info.persistent);
        assert_eq!(info.set_by, "root");
        assert_eq!(info.set_at_ms, 99);
        assert_eq!(state.lockdown_reason(), "incident");

        state.unlock();
        assert!(!state.is_locked_down());
        assert!(state.lockdown_info().is_none());
    }

    #[test]
    fn a_transient_lockdown_is_not_persistent() {
        let state = EmergencyState::default();
        state.lockdown("drill");
        let info = state.lockdown_info().expect("lockdown info");
        assert!(!info.persistent);
    }
}
