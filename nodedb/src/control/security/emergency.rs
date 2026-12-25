// SPDX-License-Identifier: BUSL-1.1

//! Emergency & incident response: lockdown, break-glass, bulk suspend, two-party auth.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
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
    pending: PendingApprovals,
}

type PendingApprovals = Arc<RwLock<std::collections::HashMap<String, (String, u64)>>>;

/// A completed approval held for one action. It left the pending set when it
/// was claimed, so no other action can use it. Dropping it unspent puts it
/// back, so a refused action can be retried.
#[derive(Debug)]
pub struct ApprovalHold {
    pending: PendingApprovals,
    op_key: String,
    first_approver: String,
    approved_at_secs: u64,
    spent: bool,
}

impl ApprovalHold {
    /// The approver whose approval this hold completed.
    pub fn first_approver(&self) -> &str {
        &self.first_approver
    }

    /// The action committed: the approval is used up.
    pub fn spend(&mut self) {
        self.spent = true;
    }
}

impl Drop for ApprovalHold {
    fn drop(&mut self) {
        if self.spent {
            return;
        }
        // An approval started meanwhile is newer, so it stays.
        self.pending
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .entry(std::mem::take(&mut self.op_key))
            .or_insert_with(|| {
                (
                    std::mem::take(&mut self.first_approver),
                    self.approved_at_secs,
                )
            });
    }
}

/// What one call of [`EmergencyState::submit_two_party_approval`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TwoPartyApproval {
    /// The approval waits for a second, different approver.
    Pending,
    /// A second approver completed the approval. The operation proceeds.
    Satisfied {
        /// The approver whose approval this one completed.
        first_approver: String,
    },
}

impl TwoPartyApproval {
    /// True when the operation still waits for a second approver.
    pub fn is_pending(&self) -> bool {
        matches!(self, Self::Pending)
    }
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
                pending: Arc::default(),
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

    /// Submit an approval for a two-party operation. The first approval
    /// stays [`TwoPartyApproval::Pending`]. A second, different approver
    /// completes it and the result names the first approver. A completed
    /// approval is spent at once.
    pub fn submit_two_party_approval(&self, operation: &str, approver: &str) -> TwoPartyApproval {
        match self.claim_two_party_approval(operation, approver) {
            None => TwoPartyApproval::Pending,
            Some(mut hold) => {
                hold.spend();
                TwoPartyApproval::Satisfied {
                    first_approver: hold.first_approver().to_string(),
                }
            }
        }
    }

    /// Record `approver`'s approval of `operation`. `None` when it waits for a
    /// second approver. A completed approval is claimed for one action: call
    /// [`ApprovalHold::spend`] once that action committed.
    pub fn claim_two_party_approval(
        &self,
        operation: &str,
        approver: &str,
    ) -> Option<ApprovalHold> {
        let now = now_secs();
        let op_key = operation.to_uppercase();
        let mut pending = self
            .two_party
            .pending
            .write()
            .unwrap_or_else(|p| p.into_inner());

        if let Some((first_approver, approved_at_secs)) = pending.get(&op_key).cloned() {
            // Expire after 5 minutes.
            // A clock that stepped back counts as no time passed.
            if now.saturating_sub(approved_at_secs) > 300 {
                pending.insert(op_key, (approver.into(), now));
                return None;
            }
            if first_approver == approver {
                return None; // Same person — still pending.
            }
            pending.remove(&op_key);
            info!(
                operation = %operation,
                first = %first_approver,
                second = %approver,
                "two-party authorization satisfied"
            );
            return Some(ApprovalHold {
                pending: Arc::clone(&self.two_party.pending),
                op_key,
                first_approver,
                approved_at_secs,
                spent: false,
            });
        }

        // First approval.
        pending.insert(op_key, (approver.into(), now));
        None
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
#[path = "emergency_tests.rs"]
mod tests;
