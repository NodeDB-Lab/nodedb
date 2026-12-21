// SPDX-License-Identifier: BUSL-1.1

//! Account-status blocking from a JWT claim.
//!
//! `[auth.jwt] status_claim` names the claim carrying the provider's account
//! state; `blocked_statuses` lists the values that deny access. The check runs
//! in the JWKS registry right after signature, issuer, audience, and time
//! validation, before any identity is issued, so it covers both bearer routes
//! (HTTP static providers and native/OIDC catalog providers).
//!
//! Comparison is case-insensitive: a provider that spells the value
//! `"Suspended"` must not slip past a configured `"suspended"`.
//!
//! A token that does not carry the claim at all — or carries it as JSON `null`
//! — is **not** blocked: the operator asked for specific values to be denied,
//! not for the claim to be mandatory. A claim that is present but structurally
//! uncomparable (an object) *is* rejected, because status blocking is on and
//! the value cannot be evaluated.

use crate::control::security::jwt::{JwtClaims, JwtError};
use crate::control::security::jwt_policy::resolve_claim;

/// Reject a verified token whose status claim carries a blocked value.
///
/// Inert when no `status_claim` is configured or `blocked_statuses` is empty.
pub fn check_blocked_status(
    status_claim: Option<&str>,
    blocked_statuses: &[String],
    claims: &JwtClaims,
) -> Result<(), JwtError> {
    let Some(claim_name) = status_claim else {
        return Ok(());
    };
    if blocked_statuses.is_empty() {
        return Ok(());
    }
    // `status_claim` is an operator-supplied claim name, so it is resolved the
    // same way every other configured claim name is: exact key first, dotted
    // path second. A nested provider status must not be silently unreachable —
    // that would turn status blocking off without any signal.
    let Some(value) = resolve_claim(&claims.extra, claim_name) else {
        return Ok(());
    };

    match value {
        serde_json::Value::Null => Ok(()),
        serde_json::Value::String(status) => reject_if_blocked(status, blocked_statuses),
        serde_json::Value::Bool(flag) => reject_if_blocked(&flag.to_string(), blocked_statuses),
        serde_json::Value::Number(number) => {
            reject_if_blocked(&number.to_string(), blocked_statuses)
        }
        serde_json::Value::Array(items) => {
            for item in items {
                match item {
                    serde_json::Value::String(status) => {
                        reject_if_blocked(status, blocked_statuses)?
                    }
                    // A non-string element cannot be compared against the
                    // configured list; treat it the same as an uncomparable
                    // scalar rather than skipping it.
                    _ => return Err(JwtError::BlockedStatus),
                }
            }
            Ok(())
        }
        // Present but uncomparable while blocking is enabled — fail closed.
        serde_json::Value::Object(_) => Err(JwtError::BlockedStatus),
    }
}

fn reject_if_blocked(status: &str, blocked_statuses: &[String]) -> Result<(), JwtError> {
    if blocked_statuses
        .iter()
        .any(|blocked| blocked.eq_ignore_ascii_case(status))
    {
        return Err(JwtError::BlockedStatus);
    }
    Ok(())
}

#[cfg(test)]
#[path = "status_tests.rs"]
mod tests;
