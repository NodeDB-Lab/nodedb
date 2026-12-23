// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral emergency & incident response DDL commands.
//!
//! ```sql
//! EMERGENCY LOCKDOWN REASON 'security incident' [PERSIST | TRANSIENT]
//! EMERGENCY UNLOCK
//! BLACKLIST AUTH USERS WHERE email LIKE '%@compromised.com' WITH KILL SESSIONS
//! ```
//!
//! The superuser gates, two-party approval check, emergency-state mutation,
//! blacklist / session side effects, and audit records run here. The result
//! is the protocol-neutral [`DdlResult`] with its SQLSTATE codes, messages,
//! and command tags.

use crate::config::server::UnlockRequires;
use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::security::blacklist::store::BlacklistStore;
use crate::control::security::emergency::TwoPartyApproval;
use crate::control::security::emergency_latch::{census, two_party_applies};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;

use super::super::result::{DdlError, DdlResult};
use super::replicate::propose_and_apply_async;

/// Construct a [`DdlError`] from a SQLSTATE code and a message.
fn err(sqlstate: &str, message: impl Into<String>) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// Build a single-tag status result.
fn status(command: impl Into<String>) -> Vec<DdlResult> {
    vec![DdlResult::Status {
        command: command.into(),
        rows_affected: None,
    }]
}

/// EMERGENCY LOCKDOWN REASON '...' [PERSIST | TRANSIENT]
///
/// `PERSIST` (the default) stores the lockdown in the catalog on every node,
/// so it survives a restart. `TRANSIENT` holds it in this node's memory only.
pub async fn emergency_lockdown(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(err("42501", "permission denied: requires superuser"));
    }

    let (persist, parts) = split_lockdown_mode(parts, state.emergency.default_persist());
    let reason = parts
        .iter()
        .position(|p| p.to_uppercase() == "REASON")
        .map(|i| parts[i + 1..].join(" ").trim_matches('\'').to_string())
        .unwrap_or_else(|| "no reason provided".into());

    // The second approver confirms this exact lockdown: its mode and reason.
    // The reason goes in as hex, so the approval key's case folding cannot
    // merge two reasons that differ only in case.
    let reason_hex: String = reason.bytes().map(|b| format!("{b:02x}")).collect();
    let approval = format!(
        "EMERGENCY LOCKDOWN|{}|{reason_hex}",
        if persist { "PERSIST" } else { "TRANSIENT" }
    );
    let gate = two_party_gate(state, identity, "EMERGENCY LOCKDOWN", &approval)?;
    let two_party = gate.applied;
    // Both approvers set the lockdown, so neither can use the key alone.
    let set_by = gate.approvers(identity);

    if persist {
        let set_at_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        // A lockdown runs even when the store refuses the row, such as during an
        // audit outage. The node locks locally and the reply names the gap.
        if let Err(e) = propose_and_apply_async(
            state,
            &CatalogEntry::PutEmergencyLockdown {
                reason: reason.clone(),
                set_by: set_by.clone(),
                set_at_ms,
            },
        )
        .await
        {
            state.emergency.lockdown_by(&reason, &set_by);
            state.audit_record(
                crate::control::security::audit::AuditEvent::AdminAction,
                Some(identity.tenant_id),
                &identity.username,
                &format!(
                    "EMERGENCY LOCKDOWN (local only, could not persist): {reason}: {}",
                    e.message
                ),
            );
            return Ok(status(format!(
                "EMERGENCY LOCKDOWN (this node only, not persisted: {})",
                e.message
            )));
        }
    } else {
        state.emergency.lockdown_by(&reason, &set_by);
    }

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!(
            "EMERGENCY LOCKDOWN ({}): {reason}{}",
            if persist { "persist" } else { "transient" },
            if two_party {
                ""
            } else {
                " (degraded: fewer than two eligible superusers)"
            }
        ),
    );

    Ok(status("EMERGENCY LOCKDOWN"))
}

/// The outcome of a satisfied or skipped two-party check.
pub(super) struct TwoPartyGate {
    /// Whether two approvers were required and both approved.
    applied: bool,
    /// The approver who started the approval, when one applied.
    first_approver: Option<String>,
    /// The approval key a completed check left pending, for [`Self::spend`].
    unspent: Option<String>,
}

impl TwoPartyGate {
    /// The approvers to record for an action this gate cleared: the identity
    /// that ran the statement, then the first approver when two approved.
    pub(super) fn approvers(&self, identity: &AuthenticatedIdentity) -> String {
        match &self.first_approver {
            Some(first) => format!("{},{first}", identity.username),
            None => identity.username.clone(),
        }
    }

    /// Spend the completed approval [`two_party_check`] left pending. Call it
    /// once the action committed. A gate that needed no approval, or spent it
    /// already, spends nothing.
    pub(super) fn spend(&self, state: &SharedState) {
        if let (Some(approval), Some(first)) = (&self.unspent, &self.first_approver) {
            state.emergency.spend_two_party_approval(approval, first);
        }
    }
}

/// Two-party approval for `operation`, keyed by `approval`: the operation with
/// the parameters both approvers confirm. It applies when `operation` is listed
/// in `two_party_require_for` and two eligible superusers exist. With fewer,
/// the operation runs with one. A first approval returns `42000` and waits.
/// A completed approval is spent at once.
pub(super) fn two_party_gate(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    operation: &str,
    approval: &str,
) -> Result<TwoPartyGate, DdlError> {
    run_gate(state, identity, operation, approval, true)
}

/// [`two_party_gate`] for an action that can still be refused after the
/// gate. A completed approval stays pending until [`TwoPartyGate::spend`]
/// runs after the commit. A refusal before it keeps the first approval, and
/// the second approver can retry.
pub(super) fn two_party_check(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    operation: &str,
    approval: &str,
) -> Result<TwoPartyGate, DdlError> {
    run_gate(state, identity, operation, approval, false)
}

/// [`two_party_gate`] when `spend` is true, else [`two_party_check`].
fn run_gate(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    operation: &str,
    approval: &str,
    spend: bool,
) -> Result<TwoPartyGate, DdlError> {
    let census = census(state);
    if !(state.emergency.requires_two_party(operation) && two_party_applies(&census)) {
        return Ok(TwoPartyGate {
            applied: false,
            first_approver: None,
            unspent: None,
        });
    }
    if state.emergency.two_person_enrolled() && !census.is_eligible(&identity.username) {
        return Err(err(
            "42501",
            format!("this superuser is still pending and cannot approve {operation} yet"),
        ));
    }
    let outcome = if spend {
        state
            .emergency
            .submit_two_party_approval(approval, &identity.username)
    } else {
        state
            .emergency
            .check_two_party_approval(approval, &identity.username)
    };
    match outcome {
        TwoPartyApproval::Pending => Err(err(
            "42000",
            "two-party authorization required: waiting for second admin approval",
        )),
        TwoPartyApproval::Satisfied { first_approver } => Ok(TwoPartyGate {
            applied: true,
            first_approver: Some(first_approver),
            unspent: (!spend).then(|| approval.to_string()),
        }),
    }
}

/// Split a trailing `PERSIST` or `TRANSIENT` off the statement words.
/// A statement with neither takes `default_persist`, the `[emergency]
/// lockdown_default_mode`.
fn split_lockdown_mode<'a>(parts: &'a [&'a str], default_persist: bool) -> (bool, &'a [&'a str]) {
    match parts.last().map(|p| p.to_uppercase()).as_deref() {
        Some("TRANSIENT") => (false, &parts[..parts.len() - 1]),
        Some("PERSIST") => (true, &parts[..parts.len() - 1]),
        _ => (default_persist, parts),
    }
}

/// The `'<key>'` of `EMERGENCY UNLOCK WITH KEY '<key>'`, or `None` when the
/// statement has no `WITH KEY`.
fn recovery_key_argument<'a>(parts: &[&'a str]) -> Option<&'a str> {
    if parts.len() != 5
        || !parts[2].eq_ignore_ascii_case("WITH")
        || !parts[3].eq_ignore_ascii_case("KEY")
    {
        return None;
    }
    let key = parts[4].trim_matches('\'');
    (!key.is_empty()).then_some(key)
}

/// EMERGENCY UNLOCK [WITH KEY '<key>']
pub async fn emergency_unlock(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(err("42501", "permission denied: requires superuser"));
    }
    // `EMERGENCY UNLOCK WITH KEY '<key>'` takes the recovery key path.
    if parts.len() > 2 {
        let Some(key) = recovery_key_argument(parts) else {
            return Err(err("42601", "syntax: EMERGENCY UNLOCK [WITH KEY '<key>']"));
        };
        return Box::pin(super::emergency_recovery::unlock_with_key(
            state, identity, key,
        ))
        .await;
    }
    if state.emergency.settings().unlock_requires == UnlockRequires::SuperuserAndRecoveryKey {
        return Err(err(
            "42501",
            "this node needs the recovery key to unlock: run EMERGENCY UNLOCK WITH KEY '<key>'",
        ));
    }
    let gate = two_party_check(state, identity, "EMERGENCY UNLOCK", "EMERGENCY UNLOCK")?;

    // An unlock restores access, so its record comes first.
    // A lockdown removes access, so it runs even when the audit log is down.
    super::audit_intent::record_action_intent(
        state,
        identity,
        Some(identity.tenant_id),
        "EMERGENCY UNLOCK",
    )?;
    if lockdown_row_stored(state) {
        propose_and_apply_async(state, &CatalogEntry::ClearEmergencyLockdown).await?;
    }
    state.emergency.unlock();
    gate.spend(state);

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        "EMERGENCY UNLOCK",
    );

    Ok(status("EMERGENCY UNLOCK"))
}

/// A persisted lockdown is a catalog row, and a clear of it reaches every
/// node. After a one-boot override the node is open but the row remains, and a
/// transient re-issue leaves it in place, so the row decides, not the
/// in-memory state. An unreadable catalog counts as stored.
pub(super) fn lockdown_row_stored(state: &SharedState) -> bool {
    state
        .credentials
        .catalog()
        .load_emergency_lockdown()
        .map(|row| row.is_some())
        .unwrap_or(true)
        || state
            .emergency
            .lockdown_info()
            .is_some_and(|info| info.persistent)
}

/// BLACKLIST AUTH USERS WHERE email LIKE '%@compromised.com' [WITH KILL SESSIONS]
pub async fn bulk_blacklist(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(err("42501", "permission denied: requires superuser"));
    }

    // Parse: BLACKLIST AUTH USERS WHERE email LIKE '<pattern>' [WITH KILL SESSIONS]
    let like_idx = parts
        .iter()
        .position(|p| p.to_uppercase() == "LIKE")
        .ok_or_else(|| err("42601", "missing LIKE clause"))?;
    let pattern = parts
        .get(like_idx + 1)
        .map(|s| s.trim_matches('\''))
        .unwrap_or("");

    let kill_sessions = parts.iter().any(|p| p.to_uppercase() == "KILL");

    // Find matching auth users.
    let all_users = state.auth_users.list(false);
    let mut blacklisted_count = 0u32;
    let mut write_error = None;

    for user in &all_users {
        let matches = crate::bridge::scan_filter::sql_like_match(&user.email, pattern, false)
            || crate::bridge::scan_filter::sql_like_match(&user.username, pattern, false);
        if matches {
            let entry = BlacklistStore::user_entry(
                &user.id,
                &format!("bulk blacklist: pattern '{pattern}'"),
                &identity.username,
                0, // Permanent.
            );
            if let Err(error) =
                super::blacklist::propose_blacklist_entry(state, entry, kill_sessions).await
            {
                write_error = Some(error);
                break;
            }
            blacklisted_count += 1;
        }
    }

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!(
            "bulk blacklist: pattern '{pattern}', {blacklisted_count} users{}",
            if kill_sessions {
                ", sessions killed on every node"
            } else {
                ""
            }
        ),
    );

    // The audit record covers the entries written before a write error.
    if let Some(error) = write_error {
        return Err(error);
    }

    Ok(status(format!("BLACKLIST {blacklisted_count}")))
}
