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
