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
mod tests {
    use super::*;

    fn fact(name: &str, since: u64) -> SuperuserFact {
        SuperuserFact {
            username: name.into(),
            superuser_since: since,
        }
    }

    const DAY: u64 = 24 * 3600;

    #[test]
    fn a_superuser_made_before_enrollment_needs_no_cooling() {
        let facts = [fact("old", 900), fact("new", 1001)];
        let c = census_of(&facts, 1002, DAY, true, 1000);
        assert_eq!(c.eligible, vec!["old".to_string()]);
        assert_eq!(c.pending.len(), 1);
        assert_eq!(c.pending[0].0, "new");
    }

    #[test]
    fn with_the_latch_off_every_superuser_is_eligible() {
        let facts = [fact("a", 1000), fact("b", 100_000)];
        let c = census_of(&facts, 100_001, DAY, false, 0);
        assert_eq!(c.eligible, vec!["a", "b"]);
        assert!(c.pending.is_empty());
    }

    #[test]
    fn with_the_latch_on_a_new_superuser_waits_out_the_cooling_period() {
        let facts = [fact("old", 0), fact("new", 1000)];
        let early = census_of(&facts, 1000 + DAY - 1, DAY, true, 0);
        assert_eq!(early.eligible, vec!["old"]);
        assert_eq!(early.pending, vec![("new".to_string(), 1000 + DAY)]);
        let later = census_of(&facts, 1000 + DAY, DAY, true, 0);
        assert_eq!(later.eligible, vec!["new", "old"]);
        assert!(later.pending.is_empty());
    }

    #[test]
    fn a_user_with_an_unknown_start_is_eligible_under_the_latch() {
        let c = census_of(&[fact("legacy", 0)], 5, DAY, true, 0);
        assert_eq!(c.eligible, vec!["legacy"]);
    }

    #[test]
    fn two_party_applies_only_with_two_eligible_superusers() {
        let one = census_of(&[fact("a", 0)], 5, DAY, true, 0);
        assert!(!two_party_applies(&one));
        let two = census_of(&[fact("a", 0), fact("b", 0)], 5, DAY, true, 0);
        assert!(two_party_applies(&two));
        let one_and_pending = census_of(&[fact("a", 0), fact("b", 4)], 5, DAY, true, 0);
        assert!(!two_party_applies(&one_and_pending));
    }
}
