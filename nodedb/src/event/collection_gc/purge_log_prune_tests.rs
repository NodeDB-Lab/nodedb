use super::*;

#[test]
fn a_prune_is_proposed_only_past_retention() {
    assert_eq!(prune_cutoff(None, 1_000, 100), None);
    assert_eq!(prune_cutoff(Some(950), 1_000, 100), None);
    assert_eq!(prune_cutoff(Some(899), 1_000, 100), Some(900));
    assert_eq!(prune_cutoff(Some(0), 50, 100), None);
}
