// SPDX-License-Identifier: BUSL-1.1

//! The recovery key: `EMERGENCY SET RECOVERY KEY` and
//! `EMERGENCY UNLOCK WITH KEY '<key>'`.
//!
//! ```sql
//! EMERGENCY SET RECOVERY KEY
//! EMERGENCY UNLOCK WITH KEY '<key>'
//! ```
//!
//! The key unlocks a lockdown when the usual unlock is not enough or not
//! wanted. Ten conditions guard it. Conditions 1 to 5 always hold. Conditions
//! 6 to 10 follow the `[emergency]` config. Conditions 7 and 10 need two
//! eligible superusers, and with fewer the unlock runs without them.

use std::time::{Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value as JsonValue};

use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::security::audit::AuditEvent;
use crate::control::security::emergency_latch::{census, two_party_applies};
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity};
use crate::control::security::net::cidr::Cidr;
use crate::control::security::recovery_key;
use crate::control::server::response_shape::types::{ColumnSpec, DdlColType, ShapedRows};
use crate::control::state::SharedState;

use super::super::result::{DdlError, DdlResult};
use super::replicate::propose_and_apply_async;

const KEY_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("item", DdlColType::Text),
    ColumnSpec::new("value", DdlColType::Text),
];

fn err(sqlstate: &str, message: impl Into<String>) -> DdlError {
    DdlError::new(sqlstate, message)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Condition 1: a superuser login, not an API key.
fn require_superuser_login(identity: &AuthenticatedIdentity) -> Result<(), DdlError> {
    if !identity.is_superuser {
        return Err(err("42501", "permission denied: requires superuser"));
    }
    if matches!(identity.auth_method, AuthMethod::ApiKey) {
        return Err(err(
            "42501",
            "the recovery key needs a superuser login, not an API key",
        ));
    }
    Ok(())
}

/// EMERGENCY SET RECOVERY KEY
///
/// Generates a key, stores its hash on every node and shows the key once.
/// A new key replaces the old one.
pub async fn set_recovery_key(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
) -> Result<Vec<DdlResult>, DdlError> {
    require_superuser_login(identity)?;
    // A key set during a lockdown would let the superuser who holds the
    // session unlock it with a key nobody else has seen.
    if state.emergency.lockdown_info().is_some() {
        return Err(err(
            "55000",
            "EMERGENCY SET RECOVERY KEY is refused while a lockdown is active",
        ));
    }
    let key = recovery_key::generate_key().map_err(|e| DdlError::from_error(&e))?;
    let hash = recovery_key::hash_key(&key).map_err(|e| DdlError::from_error(&e))?;
    propose_and_apply_async(
        state,
        &CatalogEntry::PutRecoveryKey {
            hash,
            set_by: identity.username.clone(),
            set_at_ms: now_ms(),
        },
    )
    .await?;
    state.audit_record(
        AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        "EMERGENCY SET RECOVERY KEY",
    );
    let mut rows = Vec::new();
    for (item, value) in [
        ("recovery_key", key),
        (
            "note",
            "Store this key offline. The server shows it once and keeps only a hash. \
             A successful unlock with the key removes it."
                .to_string(),
        ),
    ] {
        let mut row = Map::new();
        row.insert("item".into(), JsonValue::String(item.to_string()));
        row.insert("value".into(), JsonValue::String(value));
        rows.push(row);
    }
    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(
        ColumnSpec::names(KEY_COLUMNS),
        rows,
    ))])
}

/// The stored lockdown row as lockdown facts, for a node a one-boot override
/// opened. A node with no row, or with a catalog it cannot read, has none.
fn stored_lockdown_info(
    state: &SharedState,
) -> Option<crate::control::security::emergency::LockdownInfo> {
    let row = state
        .credentials
        .catalog()
        .load_emergency_lockdown()
        .ok()
        .flatten()?;
    Some(crate::control::security::emergency::LockdownInfo {
        reason: row.reason,
        set_by: row.set_by,
        set_at_ms: row.set_at_ms,
        persistent: true,
    })
}

/// EMERGENCY UNLOCK WITH KEY '<key>'
pub async fn unlock_with_key(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    key: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let emergency = &state.emergency;
    let cfg = emergency.settings();

    // 1. A superuser login.
    require_superuser_login(identity)?;

    // 8. The statement comes from an allowed source.
    check_source(state, identity, &cfg.recovery_allow_from)?;

    // 2. A lockdown is active. A stored row is the lockdown the key lifts: a
    // transient re-issue over it or a one-boot override leaves it in place,
    // and the conditions below judge when and by whom it was set.
    let Some(info) = stored_lockdown_info(state).or_else(|| emergency.lockdown_info()) else {
        return Err(err("55000", "no emergency lockdown is active"));
    };

    // 4. Failed tries: a locked user does not even reach the check.
    let now = Instant::now();
    if let Some(wait) = emergency
        .recovery_attempts()
        .locked_for(&identity.username, now)
    {
        refuse_audit(state, identity, "locked out after wrong keys");
        return Err(err(
            "42501",
            format!("too many wrong recovery keys: retry in {wait} seconds"),
        ));
    }

    // 3. The key matches.
    let stored = state
        .credentials
        .catalog()
        .load_recovery_key()
        .map_err(|e| DdlError::from_error(&e))?
        .ok_or_else(|| {
            err(
                "55000",
                "no recovery key is set: run EMERGENCY SET RECOVERY KEY before a lockdown",
            )
        })?;
    if !recovery_key::key_matches(&stored.hash, key) {
        let locked = emergency
            .recovery_attempts()
            .record_failure(&identity.username, now);
        refuse_audit(
            state,
            identity,
            if locked {
                "wrong key, user locked out"
            } else {
                "wrong key"
            },
        );
        return Err(err("42501", "recovery key refused"));
    }

    let census = census(state);
    let two_eligible = two_party_applies(&census);
    let now_ms = now_ms();

    // 5b. The key was set before the lockdown began.
    if stored.set_at_ms > info.set_at_ms {
        refuse_audit(state, identity, "key set after the lockdown began");
        return Err(err(
            "55000",
            "the recovery key was set after the lockdown began: set a key before the next lockdown",
        ));
    }

    // 6. The lockdown has lasted long enough.
    let lasted_ms = now_ms.saturating_sub(info.set_at_ms);
    let needed_ms = cfg.recovery_min_lock_secs.saturating_mul(1000);
    if lasted_ms < needed_ms {
        let wait = (needed_ms - lasted_ms).div_ceil(1000);
        refuse_audit(state, identity, "lockdown too recent");
        return Err(err(
            "55000",
            format!(
                "the lockdown must last {wait} more seconds before the recovery key unlocks it"
            ),
        ));
    }

    // 7. A different superuser than the one who set the lockdown. The rule
    // holds only while an eligible superuser outside the setters exists, so
    // a lockdown set by both of two superusers can still be lifted.
    let setters: Vec<&str> = info.set_by.split(',').collect();
    let another_eligible = census
        .eligible
        .iter()
        .any(|user| !setters.contains(&user.as_str()));
    if cfg.recovery_distinct_actor
        && two_eligible
        && another_eligible
        && !info.set_by.is_empty()
        && setters.contains(&identity.username.as_str())
    {
        refuse_audit(state, identity, "same superuser as the lockdown");
        return Err(err(
            "42501",
            "another superuser than the one who set the lockdown must use the recovery key",
        ));
    }

    // 9. The key is not too old.
    if cfg.recovery_key_max_age_days > 0 {
        let max_ms = u64::from(cfg.recovery_key_max_age_days) * 86_400_000;
        if now_ms.saturating_sub(stored.set_at_ms) > max_ms {
            refuse_audit(state, identity, "key too old");
            return Err(err(
                "55000",
                format!(
                    "the recovery key is older than {} days: set a new key",
                    cfg.recovery_key_max_age_days
                ),
            ));
        }
    }

    // 10. A second eligible superuser approves.
    if cfg.recovery_require_second_approver && two_eligible {
        if emergency.two_person_enrolled() && !census.is_eligible(&identity.username) {
            refuse_audit(state, identity, "superuser still pending");
            return Err(err(
                "42501",
                "this superuser is still pending and cannot approve a recovery key unlock",
            ));
        }
        if emergency.submit_two_party_approval("EMERGENCY UNLOCK WITH KEY", &identity.username) {
            return Err(err(
                "42000",
                "two-party authorization required: waiting for a second eligible superuser to repeat the statement",
            ));
        }
    }

    // An unlock restores access, so its record comes first.
    super::audit_intent::record_action_intent(
        state,
        identity,
        Some(identity.tenant_id),
        "EMERGENCY UNLOCK WITH KEY",
    )?;
    if super::emergency_ddl::lockdown_row_stored(state) {
        propose_and_apply_async(state, &CatalogEntry::ClearEmergencyLockdown).await?;
    }
    emergency.unlock();
    // 5. Single use. A failure leaves the key valid, so the audit says so.
    if let Err(error) = propose_and_apply_async(state, &CatalogEntry::ClearRecoveryKey).await {
        state.audit_record(
            AuditEvent::AdminAction,
            Some(identity.tenant_id),
            &identity.username,
            "EMERGENCY UNLOCK WITH KEY: the lockdown is lifted but the recovery key could not be cleared: set a new key",
        );
        return Err(error);
    }
    emergency.recovery_attempts().clear(&identity.username);
    state.audit_record(
        AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!(
            "EMERGENCY UNLOCK WITH KEY{}",
            if two_eligible {
                ""
            } else {
                " (degraded: fewer than two eligible superusers)"
            }
        ),
    );
    Ok(vec![DdlResult::Status {
        command: "EMERGENCY UNLOCK".into(),
        rows_affected: None,
    }])
}

/// Condition 8. An empty list allows any source. A list refuses an unknown
/// source, so work outside a client connection never passes it.
fn check_source(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    allow_from: &[String],
) -> Result<(), DdlError> {
    if allow_from.is_empty() {
        return Ok(());
    }
    let peer = crate::control::server::shared::session::peer_scope::current();
    if source_allowed(allow_from, peer) {
        return Ok(());
    }
    refuse_audit(
        state,
        identity,
        &match peer {
            Some(ip) => format!("source {ip} is not in recovery_allow_from"),
            None => "source address unknown".to_string(),
        },
    );
    Err(err(
        "42501",
        "EMERGENCY UNLOCK WITH KEY is not allowed from this source: run it from an address listed in `[emergency] recovery_allow_from`",
    ))
}

fn source_allowed(allow_from: &[String], peer: Option<std::net::IpAddr>) -> bool {
    let Some(peer) = peer else {
        return false;
    };
    allow_from
        .iter()
        .filter_map(|entry| Cidr::parse(entry))
        .any(|block| block.contains(&peer))
}

fn refuse_audit(state: &SharedState, identity: &AuthenticatedIdentity, reason: &str) {
    state.audit_record(
        AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("EMERGENCY UNLOCK WITH KEY refused: {reason}"),
    );
}

#[cfg(test)]
mod source_tests {
    use super::source_allowed;

    fn list(entries: &[&str]) -> Vec<String> {
        entries.iter().map(|e| e.to_string()).collect()
    }

    #[test]
    fn an_address_inside_a_listed_block_passes() {
        let allow = list(&["10.0.0.0/8", "::1/128"]);
        assert!(source_allowed(&allow, Some("10.9.8.7".parse().unwrap())));
        assert!(source_allowed(&allow, Some("::1".parse().unwrap())));
    }

    #[test]
    fn an_address_outside_every_block_is_refused() {
        let allow = list(&["10.0.0.0/8"]);
        assert!(!source_allowed(
            &allow,
            Some("192.168.1.5".parse().unwrap())
        ));
    }

    #[test]
    fn an_unknown_source_is_refused() {
        assert!(!source_allowed(&list(&["10.0.0.0/8"]), None));
    }
}
