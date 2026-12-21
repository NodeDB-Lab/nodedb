use super::scoped_counts;

#[test]
fn non_superuser_counts_only_its_tenant() {
    assert_eq!(scoped_counts([1u64, 1, 2, 3].into_iter(), false, 1), (2, 1));
}

#[test]
fn superuser_counts_every_tenant() {
    assert_eq!(scoped_counts([1u64, 1, 2, 3].into_iter(), true, 1), (4, 3));
}
