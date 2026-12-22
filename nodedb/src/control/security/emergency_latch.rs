// SPDX-License-Identifier: BUSL-1.1

//! Eligible superusers and the two-person latch.
//!
//! Two-person mode (latch 1) turns on when `[emergency] require_two_superusers`
//! is true AND two eligible superusers exist. The node then records the latch
//! in the catalog. Only a config change and a restart remove it, so a
//! superuser cannot switch it off by deactivating the others.
//!
//! While latch 1 is on, a new or promoted superuser stays pending for
//! `superuser_cooling_hours` (latch 2). A pending superuser has full powers.
//! It does not count as eligible: not as a second approver, not for latch 1,
//! and not for the last-two protection.

use std::time::{SystemTime, UNIX_EPOCH};

use crate::control::security::catalog::emergency::StoredTwoPersonLatch;
use crate::control::state::SharedState;

/// The superusers of a node, split by eligibility.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Census {
    /// Active superusers whose cooling period is over, or who need none.
    pub eligible: Vec<String>,
    /// Active superusers still cooling, with the Unix second they become eligible.
    pub pending: Vec<(String, u64)>,
}

impl Census {
    /// Whether `user` counts as eligible.
    pub fn is_eligible(&self, user: &str) -> bool {
        self.eligible.iter().any(|name| name == user)
    }

    /// The eligible superuser a change removes or demotes, and how many
    /// eligible superusers remain after it, when fewer than two remain.
    /// `before` and `after` name the active superusers on each side of the
    /// change. A pending superuser does not count, and removing one does not
    /// lower the count.
    pub fn two_person_shortfall<'a>(
        &self,
        before: impl IntoIterator<Item = &'a str>,
        after: impl IntoIterator<Item = &'a str>,
    ) -> Option<(String, usize)> {
        let after: std::collections::BTreeSet<&str> = after
            .into_iter()
            .filter(|name| self.is_eligible(name))
            .collect();
        let removed = before
            .into_iter()
            .filter(|name| self.is_eligible(name) && !after.contains(name))
            .min()?;
        (after.len() < 2).then(|| (removed.to_string(), after.len()))
    }
}

/// One active superuser.
#[derive(Debug, Clone)]
pub struct SuperuserFact {
    pub username: String,
    /// Unix seconds the user became a superuser. `0` means unknown: eligible.
    pub superuser_since: u64,
}

/// Split `facts` into eligible and pending users at `now_secs`.
/// `cooling_applies` is false while latch 1 is off, so every user is eligible.
/// A superuser made before `enrolled_at_secs` was counted when the mode
/// turned on and is eligible with no cooling. `0` exempts nobody.
pub fn census_of(
    facts: &[SuperuserFact],
    now_secs: u64,
    cooling_secs: u64,
    cooling_applies: bool,
    enrolled_at_secs: u64,
) -> Census {
    let mut census = Census::default();
    for fact in facts {
        let eligible_at = fact.superuser_since.saturating_add(cooling_secs);
        let enrolled_with_the_mode =
            enrolled_at_secs != 0 && fact.superuser_since < enrolled_at_secs;
        if !cooling_applies
            || fact.superuser_since == 0
            || enrolled_with_the_mode
            || now_secs >= eligible_at
        {
            census.eligible.push(fact.username.clone());
        } else {
            census.pending.push((fact.username.clone(), eligible_at));
        }
    }
    census.eligible.sort();
    census.pending.sort();
    census
}

/// The active superusers of this node, from the credential store.
fn superuser_facts(state: &SharedState) -> Vec<SuperuserFact> {
    state
        .credentials
        .list_user_details()
        .into_iter()
        .filter(|u| u.is_superuser && u.is_active && !u.is_service_account)
        .map(|u| SuperuserFact {
            username: u.username,
            superuser_since: u.superuser_since,
        })
        .collect()
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// The census of `state` now.
pub fn census(state: &SharedState) -> Census {
    let emergency = &state.emergency;
    census_of(
        &superuser_facts(state),
        now_secs(),
        emergency.cooling_secs(),
        emergency.two_person_enrolled(),
        emergency.two_person_enrolled_at_secs(),
    )
}

/// Turn on two-person mode when the tick is set and two superusers are
/// eligible. The superusers count with no cooling, because the mode is not on
/// yet. A node that cannot write the record stays in one-person mode and logs
/// the error.
pub fn refresh_enrollment(state: &SharedState, at_boot: bool) {
    let emergency = &state.emergency;
    if !emergency.settings().require_two_superusers || emergency.two_person_enrolled() {
        return;
    }
    let eligible = census_of(&superuser_facts(state), now_secs(), 0, false, 0)
        .eligible
        .len();
    if eligible < 2 {
        if at_boot {
            tracing::warn!(
                eligible,
                "[emergency] require_two_superusers is set but fewer than two eligible superusers exist: two-person mode is inactive"
            );
        }
        return;
    }
    let record = StoredTwoPersonLatch {
        enrolled_at_ms: now_secs().saturating_mul(1000),
    };
    match state.credentials.catalog().put_two_person_latch(&record) {
        Ok(()) => {
            emergency.set_two_person_enrolled_at_secs(record.enrolled_at_ms / 1000);
            emergency.set_two_person_enrolled(true);
            state.audit_record(
                crate::control::security::audit::AuditEvent::AdminAction,
                None,
                "boot",
                &format!("two-person mode on: {eligible} eligible superusers"),
            );
        }
        Err(error) => {
            tracing::error!(error = %error, "could not record two-person mode, staying in one-person mode");
        }
    }
}

/// Whether an operation that needs two superusers can ask for two now.
/// With fewer than two eligible superusers the operation runs with one, and
/// the audit record says so.
pub fn two_party_applies(census: &Census) -> bool {
    census.eligible.len() >= 2
}

#[cfg(test)]
#[path = "emergency_latch_tests.rs"]
mod tests;
