use super::*;

#[test]
fn grouping_ignores_the_set_size() {
    let first = CustomCrsSetNotApplied {
        cause: "define",
        entries: 1,
        error_class: "dispatch",
    };
    let second = CustomCrsSetNotApplied {
        entries: 40,
        ..first
    };
    assert_eq!(first.grouping_key(), second.grouping_key());
    let drop = CustomCrsSetNotApplied {
        cause: "drop",
        ..first
    };
    assert_ne!(first.grouping_key(), drop.grouping_key());
}
