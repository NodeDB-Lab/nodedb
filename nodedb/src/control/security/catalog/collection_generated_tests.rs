use super::*;

/// A write that names a generated column is refused, naming it. A write
/// that omits it passes.
#[test]
fn a_supplied_generated_column_is_refused() {
    let generated = vec!["tax".to_string()];
    let error =
        refuse_generated_write("g", &generated, ["id", "tax"]).expect_err("tax is generated");
    match error {
        crate::Error::RejectedConstraint {
            constraint, detail, ..
        } => {
            assert_eq!(constraint, "generated_always");
            assert!(detail.contains("'tax'"), "{detail}");
        }
        other => panic!("unexpected error: {other:?}"),
    }
    refuse_generated_write("g", &generated, ["id", "price"]).expect("tax is omitted");
}
