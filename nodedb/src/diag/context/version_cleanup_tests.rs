use super::*;

#[test]
fn grouping_ignores_the_horizon() {
    let first = VersionCleanupFailed {
        step: "core purge",
        horizon: 5,
        error_class: "storage",
    };
    let second = VersionCleanupFailed {
        horizon: 9_000,
        ..first
    };
    assert_eq!(first.grouping_key(), second.grouping_key());
    assert_eq!(first.grouping_key(), "step=core purge cause=storage");
}
