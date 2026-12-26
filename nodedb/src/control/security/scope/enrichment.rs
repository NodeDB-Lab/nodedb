// SPDX-License-Identifier: BUSL-1.1

//! Enrich an [`AuthContext`] with scope-grant status and quota state from a
//! [`ScopeGrantStore`] and [`QuotaManager`].

use std::collections::HashSet;

use tracing::debug;

use nodedb_types::Value;

use crate::control::security::auth_context::AuthContext;
use crate::control::security::conditional::evaluate_conditions;
use crate::control::security::metering::quota::QuotaManager;
use crate::control::security::scope::grant::ScopeGrantStore;

/// Metadata key prefix for the per-scope grant status this function owns.
const SCOPE_STATUS_PREFIX: &str = "scope_status.";

/// Metadata key prefix naming the condition that withheld a granted scope.
const SCOPE_DENIED_PREFIX: &str = "scope_denied.";

/// Metadata key holding the comma-separated list of scopes in effect.
const SCOPES_KEY: &str = "scopes";

/// Metadata key prefix for the per-scope expiry timestamp this function owns.
const SCOPE_EXPIRES_PREFIX: &str = "scope_expires_at.";

/// Metadata key prefix for the per-scope quota-remaining figure this
/// function owns.
const QUOTA_REMAINING_PREFIX: &str = "quota_remaining.";

/// Metadata key prefix for the per-scope quota-percent-used figure this
/// function owns.
const QUOTA_PCT_PREFIX: &str = "quota_pct.";

/// Enrich AuthContext with scope status and quota data from the scope grant
/// and quota stores.
///
/// Populates metadata entries for `scope_status.<name>`,
/// `scope_expires_at.<name>`, `quota_remaining.<name>`, and
/// `quota_pct.<name>` so RLS predicates can reference
/// `$auth.scope_status(...)` / `$auth.quota_remaining(...)` /
/// `$auth.quota_pct(...)`.
///
/// `quota_remaining.<name>` / `quota_pct.<name>` are populated only for
/// scopes that both (a) the identity currently holds and (b) have a
/// `QuotaDefinition` registered under that scope name — `QuotaManager::get_status`
/// returns `None` for a held scope with no quota defined, and that's the
/// correct outcome: no quota metadata, not a zero-value one. Like
/// `scope_status`, this reflects quota state as of enrichment time (request
/// start), not the live value at predicate-evaluation time: usage charged by
/// the request in flight is recorded only after dispatch completes (see
/// `control::server::shared::metering`), so the value can be one request
/// stale under concurrent load. Callers needing the current live count use
/// `QuotaManager::get_status` directly (e.g. `SHOW QUOTA FOR AUTH USER`).
///
/// `now_secs` is supplied by the caller rather than read here so that the
/// clock used to *read* quota state is the same one used to *charge* it —
/// `QuotaManager` rolls a quota period over lazily on access, so a reader on a
/// different clock than the writer would roll the period over out from under
/// the recorded usage and report a full allowance. Grant conditions are
/// evaluated on that same clock, so a temporal window cannot open or close
/// midway through resolving one request.
///
/// # Conditional grants
///
/// This is the one place a scope grant is paired with the request it might
/// apply to, so it is where `WHEN` / `REQUIRE` conditions are evaluated. A
/// grant whose conditions fail contributes nothing: no `scope_status.<name>`,
/// no quota metadata, and no entry in the `scopes` list. Instead
/// `scope_denied.<name>` records the reason, so an operator (or an RLS
/// predicate) can tell "withheld by a condition" from "never granted".
///
/// `client_ip` is the request's real client address, or `None` when the
/// transport had no usable one. `REQUIRE IP` fails closed on `None` rather
/// than skipping the check — see `conditional::evaluate`.
///
/// The keys this function owns (`scope_status.*`, `scope_denied.*`,
/// `scope_expires_at.*`, `quota_remaining.*`, `quota_pct.*`, and `scopes`)
/// are cleared before it repopulates them. A JWT can carry an arbitrary
/// `metadata` claim (including its own `scope_expires` claim, which
/// `AuthContext::from_verified_jwt` stamps into `scope_expires_at.*` ahead of
/// this call), and a stale or forged entry under one of those keys would
/// otherwise survive here and answer `$auth.scope_status()` /
/// `$auth.scope_expires_at()` / `$auth.quota_remaining()` /
/// `$auth.quota_pct()` for a scope the store never granted, one a condition
/// just withheld, or one held permanently (no `expires_at` to overwrite it).
pub fn enrich_auth_context_with_scopes(
    ctx: &mut AuthContext,
    scope_grants: &ScopeGrantStore,
    quota_manager: &QuotaManager,
    org_ids: &[String],
    client_ip: Option<&str>,
    now_secs: u64,
) {
    ctx.metadata.retain(|key, _| {
        key.as_str() != SCOPES_KEY
            && !key.starts_with(SCOPE_STATUS_PREFIX)
            && !key.starts_with(SCOPE_DENIED_PREFIX)
            && !key.starts_with(SCOPE_EXPIRES_PREFIX)
            && !key.starts_with(QUOTA_REMAINING_PREFIX)
            && !key.starts_with(QUOTA_PCT_PREFIX)
    });

    // Evaluate every grant against this request first: the verdicts borrow
    // `ctx` immutably, and recording them below borrows it mutably.
    let grants = scope_grants.effective_grants(&ctx.id, org_ids);
    let verdicts: Vec<(String, Option<String>)> = grants
        .iter()
        .map(|grant| {
            let refused = evaluate_conditions(&grant.conditions, ctx, client_ip, now_secs)
                .err()
                .map(|refusal| {
                    debug!(
                        scope = %grant.scope_name,
                        session = %ctx.session_id,
                        detail = %refusal.audit_detail,
                        "scope grant withheld by a condition"
                    );
                    refusal.resource
                });
            (grant.scope_name.clone(), refused)
        })
        .collect();

    // A scope may be granted more than once (directly and through an org);
    // it applies when any one of those grants passes its conditions.
    let effective: HashSet<&str> = verdicts
        .iter()
        .filter(|(_, refused)| refused.is_none())
        .map(|(scope_name, _)| scope_name.as_str())
        .collect();

    for (scope_name, refused) in &verdicts {
        let Some(reason) = refused else {
            continue;
        };
        if !effective.contains(scope_name.as_str()) {
            ctx.metadata.insert(
                format!("{SCOPE_DENIED_PREFIX}{scope_name}"),
                Value::String(reason.clone()),
            );
        }
    }

    for scope_name in &effective {
        use crate::control::security::scope::grant::types::ScopeStatus;
        let mut status = ScopeStatus::None;
        let mut has_permanent = false;
        let mut max_expires_at: u64 = 0;
        for (grant, (_, refused)) in grants.iter().zip(verdicts.iter()) {
            if refused.is_some() || grant.scope_name.as_str() != *scope_name {
                continue;
            }
            let grant_status = grant.status();
            status = match (status, grant_status) {
                (ScopeStatus::Active, _) | (_, ScopeStatus::Active) => ScopeStatus::Active,
                (ScopeStatus::Grace, _) | (_, ScopeStatus::Grace) => ScopeStatus::Grace,
                _ => grant_status,
            };
            if grant.expires_at == 0 {
                has_permanent = true;
            } else {
                max_expires_at = max_expires_at.max(grant.expires_at);
            }
        }
        ctx.metadata.insert(
            format!("{SCOPE_STATUS_PREFIX}{scope_name}"),
            Value::String(status.to_string()),
        );
        if !has_permanent && max_expires_at > 0 {
            ctx.metadata.insert(
                format!("{SCOPE_EXPIRES_PREFIX}{scope_name}"),
                Value::Integer(max_expires_at as i64),
            );
        }
        if let Some(quota_status) = quota_manager.get_status(scope_name, &ctx.id, now_secs) {
            ctx.metadata.insert(
                format!("{QUOTA_REMAINING_PREFIX}{scope_name}"),
                Value::Integer(quota_status.remaining as i64),
            );
            ctx.metadata.insert(
                format!("{QUOTA_PCT_PREFIX}{scope_name}"),
                Value::Float(quota_status.pct_used),
            );
        }
    }

    // Also set a comma-separated list of effective scopes.
    let scope_list: Vec<&str> = effective.into_iter().collect();
    if !scope_list.is_empty() {
        ctx.metadata
            .insert(SCOPES_KEY.into(), Value::String(scope_list.join(",")));
    }
}

#[cfg(test)]
#[path = "enrichment_tests.rs"]
mod tests;
