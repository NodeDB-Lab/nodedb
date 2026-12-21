// SPDX-License-Identifier: BUSL-1.1

//! Evaluating a scope grant's conditions against the request being served.
//!
//! Every condition fails **closed**: when the input a condition needs is
//! missing, the condition fails and its grant contributes nothing. A grant
//! that cannot be honestly evaluated is not a grant that may be applied.
//!
//! * `Temporal` — reads the clock the caller passes, which is always
//!   available; a request outside the window fails.
//! * `RequireMfa` — `$auth.metadata.mfa_verified` absent or not `"true"`
//!   fails. An unauthenticated-for-MFA request is not an MFA-verified one.
//! * `RequireIp` — no client address available (a transport that never
//!   resolved without a client address, or one whose peer address did not parse)
//!   fails, exactly like risk scoring refuses an unassessed request rather
//!   than admitting it.
//! * `StepUpAuth` — `$auth.auth_time` absent or zero fails: with no known
//!   authentication time, no step-up window can be shown to hold.
//! * `RequireDeviceTrust` — `$auth.metadata.device_trusted` absent or not
//!   `"true"` fails.
//!
//! A condition payload that does not decode into a known [`GrantCondition`]
//! never reaches here: `ScopeGrantStore::open` drops the whole grant instead
//! of loading it condition-free.
//!
//! `RequireMfa` and `StepUpAuth` are the same outcome adaptive-auth risk
//! scoring already produces for `RiskDecision::StepUpMfa` — the client must
//! re-authenticate more strongly — so they carry the very same
//! [`RiskRefusal`] shape and reason string rather than a second one that
//! clients would have to learn separately.

use crate::control::security::auth_context::AuthContext;
use crate::control::security::blacklist::ip::check_ip_against_cidrs;
use crate::control::security::risk::{RiskRefusal, STEP_UP_REQUIRED};

use super::condition::GrantCondition;

/// Seconds in a day.
const SECS_PER_DAY: u64 = 86_400;

/// Seconds in an hour.
const SECS_PER_HOUR: u64 = 3_600;

/// Weekday of the Unix epoch (Thursday), as `0=Sunday`.
const EPOCH_WEEKDAY: u64 = 4;

/// Evaluate every condition on a grant.
///
/// Returns `Ok(())` when the grant is effective for this request, or the
/// refusal describing the first condition that failed.
///
/// `now_secs` is supplied by the caller rather than read here so a request's
/// scope enrichment, quota reads, and condition evaluation all agree on one
/// clock — the same reason `enrich_auth_context_with_scopes` takes it.
///
/// `client_ip` is `None` when the transport had no usable peer address; see
/// the module docs for why that fails closed rather than skipping the check.
pub fn evaluate_conditions(
    conditions: &[GrantCondition],
    auth: &AuthContext,
    client_ip: Option<&str>,
    now_secs: u64,
) -> Result<(), RiskRefusal> {
    for condition in conditions {
        match condition {
            GrantCondition::Temporal {
                start_hour,
                end_hour,
                days,
            } => {
                let (hour, weekday) = time_components(now_secs);
                if !hour_in_window(hour, *start_hour, *end_hour) {
                    return Err(RiskRefusal {
                        resource: "outside the grant's permitted hours".into(),
                        audit_detail: format!(
                            "temporal condition: hour {hour} is outside {start_hour}..{end_hour}"
                        ),
                    });
                }
                if !days.is_empty() && !days.contains(&weekday) {
                    return Err(RiskRefusal {
                        resource: "outside the grant's permitted days".into(),
                        audit_detail: format!(
                            "temporal condition: weekday {weekday} is not among {days:?}"
                        ),
                    });
                }
            }

            GrantCondition::RequireMfa => {
                if !flag_is_set(auth, "mfa_verified") {
                    return Err(RiskRefusal {
                        resource: STEP_UP_REQUIRED.into(),
                        audit_detail: format!(
                            "scope grant requires MFA but session '{}' carries no \
                             mfa_verified marker",
                            auth.session_id
                        ),
                    });
                }
            }

            GrantCondition::RequireIp { allowed_cidrs } => {
                let Some(ip) = client_ip else {
                    return Err(RiskRefusal {
                        resource: "client address unavailable for an IP-restricted grant".into(),
                        audit_detail: format!(
                            "scope grant is restricted to {allowed_cidrs:?} but no client \
                             address was available for session '{}' — dropping the grant \
                             rather than applying it unchecked",
                            auth.session_id
                        ),
                    });
                };
                if check_ip_against_cidrs(ip, allowed_cidrs).is_none() {
                    return Err(RiskRefusal {
                        resource: "request address is outside the grant's permitted networks"
                            .into(),
                        audit_detail: format!(
                            "client address {ip} matches none of {allowed_cidrs:?}"
                        ),
                    });
                }
            }

            GrantCondition::StepUpAuth { max_age_secs } => {
                let age = match auth.auth_time {
                    Some(auth_time) if auth_time > 0 => now_secs.saturating_sub(auth_time),
                    _ => {
                        return Err(RiskRefusal {
                            resource: STEP_UP_REQUIRED.into(),
                            audit_detail: format!(
                                "scope grant requires authentication within {max_age_secs}s but \
                                 session '{}' carries no authentication time",
                                auth.session_id
                            ),
                        });
                    }
                };
                if age > *max_age_secs {
                    return Err(RiskRefusal {
                        resource: STEP_UP_REQUIRED.into(),
                        audit_detail: format!(
                            "last authentication was {age}s ago, beyond the grant's \
                             {max_age_secs}s step-up window"
                        ),
                    });
                }
            }

            GrantCondition::RequireDeviceTrust => {
                if !flag_is_set(auth, "device_trusted") {
                    return Err(RiskRefusal {
                        resource: "trusted device required".into(),
                        audit_detail: format!(
                            "scope grant requires device trust but session '{}' carries no \
                             device_trusted marker",
                            auth.session_id
                        ),
                    });
                }
            }
        }
    }
    Ok(())
}

/// True when `auth.metadata[key]` is an affirmative boolean flag. An absent
/// key is false — the marker has to be present and affirmative. Delegates to
/// `AuthContext::metadata_flag` so this idiom has exactly one implementation
/// shared with the risk scorer's `device_trusted` check, rather than two
/// copies that could silently drift.
fn flag_is_set(auth: &AuthContext, key: &str) -> bool {
    auth.metadata_flag(key)
}

/// Whether `hour` falls in `[start, end)`, wrapping past midnight when the
/// window's end is at or before its start (`22..6` = 22:00 through 05:59).
fn hour_in_window(hour: u8, start_hour: u8, end_hour: u8) -> bool {
    if start_hour < end_hour {
        hour >= start_hour && hour < end_hour
    } else {
        hour >= start_hour || hour < end_hour
    }
}

/// UTC hour (0-23) and weekday (0=Sunday) for a Unix timestamp.
fn time_components(now_secs: u64) -> (u8, u8) {
    let hour = ((now_secs % SECS_PER_DAY) / SECS_PER_HOUR) as u8;
    let weekday = ((now_secs / SECS_PER_DAY + EPOCH_WEEKDAY) % 7) as u8;
    (hour, weekday)
}

#[cfg(test)]
#[path = "evaluate_tests.rs"]
mod tests;
