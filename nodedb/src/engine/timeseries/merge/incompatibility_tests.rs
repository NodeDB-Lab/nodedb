use super::*;

#[test]
fn it_converts_to_a_storage_error_naming_the_reason() {
    let error = crate::Error::from(MergeIncompatibility::IntervalsDiffer {
        first_ms: 1,
        other_ms: 2,
    });
    assert!(
        matches!(&error, crate::Error::Storage { detail, .. } if detail.contains("intervals differ")),
        "{error}"
    );
}
