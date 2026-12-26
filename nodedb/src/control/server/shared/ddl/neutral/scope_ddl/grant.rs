// SPDX-License-Identifier: BUSL-1.1

//! Scope grant lifecycle: `GRANT SCOPE`, `REVOKE SCOPE`, `RENEW SCOPE`, and
//! `SHOW SCOPE GRANTS`.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::catalog_overlay::resolve_scope_grant;
use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use crate::control::server::shared::ddl::neutral::rewrite_propose::propose_rewrite;
use serde_json::{Map, Value as JsonValue};

use crate::control::security::catalog::{StoredScopeGrant, SystemCatalog};
use crate::control::security::conditional::{
    parse_conditions, render_conditions, without_terminator,
};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::scope::grant::replication::{propose_grant, propose_revoke};
use crate::control::security::scope::grant::{RenewOutcome, ScopeGrantParams, renew_stored};
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::support::{err, status};

/// Replicate a scope-grant upsert (`GRANT SCOPE`, and `RENEW SCOPE`, which
/// is the same upsert with a later expiry), surfacing failures as SQL errors.
///
/// The replication itself lives with the rest of the scope-grant apply path so
/// the expiry sweep and the DDL handlers cannot drift apart; this wrapper only
/// translates the error into what pgwire reports.
async fn propose_scope_grant(
    state: &SharedState,
    stored: &StoredScopeGrant,
) -> Result<(), DdlError> {
    propose_grant(state, stored)
        .await
        .map_err(|e| DdlError::from_error(&e))
}

/// Replicate a scope-grant removal. Same dual path as [`propose_scope_grant`].
async fn propose_scope_revoke(
    state: &SharedState,
    scope_name: &str,
    grantee_type: &str,
    grantee_id: &str,
) -> Result<(), DdlError> {
    propose_revoke(state, scope_name, grantee_type, grantee_id)
        .await
        .map_err(|e| DdlError::from_error(&e))
}

/// GRANT SCOPE '<scope>' TO <ORG|USER|ROLE> '<id>'
///     [EXPIRES '<unix ts>'] [GRACE PERIOD <duration>] [ON EXPIRE <action>]
///     [WHEN BETWEEN '<start>' AND '<end>' [ON WEEKDAYS|WEEKENDS|ALL]]
///     [REQUIRE MFA] [REQUIRE IP IN ('<cidr>', ...)]
///     [REQUIRE STEP_UP [<seconds>]] [REQUIRE DEVICE_TRUST]
///
/// The expiry clauses retire the grant on a wall clock; the condition
/// clauses leave it granted but decide, per request, whether it applies.
pub async fn grant_scope(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(err("42501", "permission denied: requires superuser"));
    }
    let parts = &without_terminator(parts)[..];
    // GRANT SCOPE '<scope>' TO <type> '<id>'
    if parts.len() < 6 {
        return Err(err(
            "42601",
            "syntax: GRANT SCOPE '<scope>' TO <ORG|USER|ROLE> '<id>'",
        ));
    }
    let scope_name = parts[2].trim_matches('\'');
    let grantee_type = parts[4].to_lowercase();
    let grantee_id = parts[5].trim_matches('\'');

    if !matches!(grantee_type.as_str(), "org" | "user" | "role" | "team") {
        return Err(err(
            "42601",
            "grantee type must be ORG, USER, ROLE, or TEAM",
        ));
    }

    // Parse optional EXPIRES, GRACE PERIOD, ON EXPIRE clauses.
    let expires_at = parse_expires(parts)?;
    let grace_period_secs = parse_grace_period(parts)?;
    let on_expire_action = parse_on_expire(parts);
    // Conditions come from the clause tail, after the grantee. A malformed
    // condition is a syntax error, never a silently unconditional grant.
    let conditions = parse_conditions(&parts[6..]).map_err(|e| err("42601", e.to_string()))?;
    let rendered_conditions = render_conditions(&conditions);

    let stored = state
        .scope_grants
        .prepare_grant(ScopeGrantParams {
            scope_name,
            grantee_type: &grantee_type,
            grantee_id,
            granted_by: &identity.username,
            expires_at,
            grace_period_secs,
            on_expire_action: &on_expire_action,
            conditions,
        })
        .map_err(|e| DdlError::from_error(&e))?;
    propose_scope_grant(state, &stored).await?;

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!(
            "granted scope '{scope_name}' to {grantee_type} '{grantee_id}' \
             with conditions: {rendered_conditions}"
        ),
    );

    Ok(status("GRANT SCOPE"))
}

/// REVOKE SCOPE '<scope>' FROM <ORG|USER|ROLE> '<id>'
pub async fn revoke_scope(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(err("42501", "permission denied: requires superuser"));
    }
    if parts.len() < 6 {
        return Err(err(
            "42601",
            "syntax: REVOKE SCOPE '<scope>' FROM <ORG|USER|ROLE> '<id>'",
        ));
    }
    let scope_name = parts[2].trim_matches('\'');
    let grantee_type = parts[4].to_lowercase();
    let grantee_id = parts[5].trim_matches('\'');

    propose_scope_revoke(state, scope_name, &grantee_type, grantee_id).await?;

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("revoked scope '{scope_name}' from {grantee_type} '{grantee_id}'"),
    );

    Ok(status("REVOKE SCOPE"))
}

/// RENEW SCOPE '<scope>' FOR <ORG|USER> '<id>' EXTEND BY <duration>
pub async fn renew_scope(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(err("42501", "permission denied: requires superuser"));
    }
    // RENEW SCOPE '<scope>' FOR <type> '<id>' EXTEND BY <duration>
    if parts.len() < 8 {
        return Err(err(
            "42601",
            "syntax: RENEW SCOPE '<scope>' FOR <ORG|USER> '<id>' EXTEND BY <duration>",
        ));
    }
    let scope_name = parts[2].trim_matches('\'');
    let grantee_type = parts[4].to_lowercase();
    let grantee_id = parts[5].trim_matches('\'');
    // `BY` can be left out.
    let duration_at = if parts[7].eq_ignore_ascii_case("BY") {
        8
    } else {
        7
    };
    let duration_str = parts.get(duration_at).copied().unwrap_or_default();
    let extend_secs = crate::control::security::time::parse_duration_secs(duration_str)
        .ok_or_else(|| err("42601", format!("invalid duration: '{duration_str}'")))?;

    let visible = |catalog: &SystemCatalog| -> crate::Result<Option<StoredScopeGrant>> {
        let committed = catalog
            .load_scope_grants_for(&grantee_type, grantee_id)?
            .into_iter()
            .find(|grant| grant.scope_name == scope_name);
        Ok(resolve_scope_grant(
            scope_name,
            &grantee_type,
            grantee_id,
            committed,
        ))
    };
    let not_found = || err("42704", "scope grant not found");
    let current = visible(state.credentials.catalog())
        .map_err(|e| DdlError::from_error(&e))?
        .ok_or_else(not_found)?;
    // Nothing to move: a permanent grant has no deadline to extend.
    if current.expires_at != 0 {
        // The deadline is computed again under the lock, so two renewals add up.
        propose_rewrite(
            state,
            visible,
            not_found(),
            |grant| {
                match renew_stored(grant.clone(), extend_secs)
                    .map_err(|e| DdlError::from_error(&e))?
                {
                    RenewOutcome::Extend(renewed) => *grant = *renewed,
                    RenewOutcome::NotFound | RenewOutcome::AlreadyPermanent => {}
                }
                Ok(Vec::new())
            },
            |stored| CatalogEntry::PutScopeGrant(Box::new(stored)),
        )
        .await?;
    }

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!(
            "renewed scope '{scope_name}' for {grantee_type} '{grantee_id}' by {duration_str}"
        ),
    );

    Ok(status("RENEW SCOPE"))
}

/// Columns of `show_scope_grants`.
pub(crate) const SHOW_SCOPE_GRANTS_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("scope", DdlColType::Text),
    ColumnSpec::new("grantee_type", DdlColType::Text),
    ColumnSpec::new("grantee_id", DdlColType::Text),
    ColumnSpec::new("status", DdlColType::Text),
    ColumnSpec::new("expires_at", DdlColType::Text),
    ColumnSpec::new("conditions", DdlColType::Text),
    ColumnSpec::new("granted_by", DdlColType::Text),
];

/// SHOW SCOPE GRANTS [EXPIRING WITHIN <duration>]
pub fn show_scope_grants(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    let mut grants =
        if let Some(within_idx) = parts.iter().position(|p| p.to_uppercase() == "WITHIN") {
            let dur_str = parts.get(within_idx + 1).copied().unwrap_or("");
            let secs = crate::control::security::time::parse_duration_secs(dur_str)
                .ok_or_else(|| err("42601", format!("invalid WITHIN duration: '{dur_str}'")))?;
            state.scope_grants.expiring_within(secs)
        } else {
            state.scope_grants.list(None)
        };
    grants.retain(|g| {
        super::super::tenant_visibility::grantee_visible(
            state,
            identity,
            &g.grantee_type,
            &g.grantee_id,
        )
    });

    let columns = ColumnSpec::names(SHOW_SCOPE_GRANTS_COLUMNS);

    let rows: Vec<_> = grants
        .iter()
        .map(|g| {
            let mut row = Map::new();
            row.insert("scope".to_string(), JsonValue::String(g.scope_name.clone()));
            row.insert(
                "grantee_type".to_string(),
                JsonValue::String(g.grantee_type.clone()),
            );
            row.insert(
                "grantee_id".to_string(),
                JsonValue::String(g.grantee_id.clone()),
            );
            row.insert(
                "status".to_string(),
                JsonValue::String(g.status().to_string()),
            );
            row.insert(
                "expires_at".to_string(),
                JsonValue::String(if g.expires_at == 0 {
                    "permanent".to_string()
                } else {
                    g.expires_at.to_string()
                }),
            );
            // An operator debugging "why isn't this grant applying?" needs
            // to see the conditions attached to it, not only its expiry.
            row.insert(
                "conditions".to_string(),
                JsonValue::String(render_conditions(&g.conditions)),
            );
            row.insert(
                "granted_by".to_string(),
                JsonValue::String(g.granted_by.clone()),
            );
            row
        })
        .collect();

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))])
}

// ── Parse helpers for time-bound GRANT SCOPE syntax ────────────────

/// Parse EXPIRES '<unix ts>' from parts. Returns 0 (permanent) if the clause is
/// absent. An unreadable or zero value is refused, because 0 makes the grant
/// permanent.
fn parse_expires(parts: &[&str]) -> Result<u64, DdlError> {
    let Some(at) = parts.iter().position(|p| p.eq_ignore_ascii_case("EXPIRES")) else {
        return Ok(0);
    };
    let value = parts.get(at + 1).map_or("", |s| s.trim_matches('\''));
    let timestamp = value
        .parse::<u64>()
        .ok()
        .filter(|ts| *ts > 0)
        .ok_or_else(|| err("42601", format!("invalid EXPIRES timestamp: '{value}'")))?;
    // Readers show and compare an expiry as a signed integer.
    if i64::try_from(timestamp).is_err() {
        return Err(err(
            "22003",
            format!("EXPIRES timestamp '{value}' is out of range"),
        ));
    }
    Ok(timestamp)
}

/// Parse GRACE PERIOD <duration> from parts. Returns 0 (no grace) if the
/// clause is absent. An unreadable duration is refused.
fn parse_grace_period(parts: &[&str]) -> Result<u64, DdlError> {
    let Some(at) = parts.iter().position(|p| p.eq_ignore_ascii_case("GRACE")) else {
        return Ok(0);
    };
    if !parts
        .get(at + 1)
        .is_some_and(|p| p.eq_ignore_ascii_case("PERIOD"))
    {
        return Err(err("42601", "GRACE must be followed by PERIOD <duration>"));
    }
    let value = parts.get(at + 2).copied().unwrap_or("");
    crate::control::security::time::parse_duration_secs(value)
        .ok_or_else(|| err("42601", format!("invalid GRACE PERIOD duration: '{value}'")))
}

/// Parse ON EXPIRE action from parts.
fn parse_on_expire(parts: &[&str]) -> String {
    let idx = parts.iter().position(|p| p.to_uppercase() == "EXPIRE");
    let Some(i) = idx else {
        return String::new();
    };
    // Check previous token is "ON".
    if i == 0 || parts[i - 1].to_uppercase() != "ON" {
        return String::new();
    }
    // ON EXPIRE GRANT SCOPE '<name>' → "grant:<name>"
    // ON EXPIRE REVOKE ALL → "revoke_all"
    let action = parts
        .get(i + 1)
        .map(|s| s.to_uppercase())
        .unwrap_or_default();
    match action.as_str() {
        "GRANT" => {
            // ON EXPIRE GRANT SCOPE '<name>'
            let scope = parts.get(i + 3).unwrap_or(&"");
            let scope = scope.trim_end_matches(';');
            format!("grant:{}", scope.trim_matches('\''))
        }
        "REVOKE" => "revoke_all".into(),
        _ => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_expiry_past_the_signed_range_is_refused() {
        let refused = parse_expires(&["EXPIRES", "'18446744073709551615'"]).unwrap_err();
        assert_eq!(refused.sqlstate, "22003");
    }

    #[test]
    fn expires_and_grace_default_only_when_absent() {
        assert_eq!(parse_expires(&["GRANT"]).unwrap(), 0);
        assert_eq!(parse_grace_period(&["GRANT"]).unwrap(), 0);
        assert_eq!(
            parse_expires(&["EXPIRES", "'1900000000'"]).unwrap(),
            1_900_000_000
        );
        assert_eq!(
            parse_grace_period(&["GRACE", "PERIOD", "2d"]).unwrap(),
            172_800
        );
    }

    #[test]
    fn on_expire_reads_the_scope_name_without_a_trailing_semicolon() {
        for scope in ["'basic'", "'basic';"] {
            assert_eq!(
                parse_on_expire(&["ON", "EXPIRE", "GRANT", "SCOPE", scope]),
                "grant:basic"
            );
        }
    }

    #[test]
    fn unreadable_expires_or_grace_is_refused() {
        for parts in [
            &["EXPIRES", "'bogus'"][..],
            &["EXPIRES"][..],
            &["EXPIRES", "0"][..],
        ] {
            assert_eq!(parse_expires(parts).unwrap_err().sqlstate, "42601");
        }
        for parts in [
            &["GRACE", "PERIOD", "bogus"][..],
            &["GRACE", "PERIOD"][..],
            &["GRACE", "2d"][..],
        ] {
            assert_eq!(parse_grace_period(parts).unwrap_err().sqlstate, "42601");
        }
    }
}
