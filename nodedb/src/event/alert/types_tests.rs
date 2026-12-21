use super::*;

#[test]
fn compare_op_evaluate() {
    assert!(CompareOp::Gt.evaluate(91.0, 90.0));
    assert!(!CompareOp::Gt.evaluate(90.0, 90.0));
    assert!(CompareOp::Gte.evaluate(90.0, 90.0));
    assert!(CompareOp::Lt.evaluate(89.0, 90.0));
    assert!(CompareOp::Lte.evaluate(90.0, 90.0));
    assert!(CompareOp::Eq.evaluate(90.0, 90.0));
    assert!(CompareOp::Neq.evaluate(91.0, 90.0));
}

#[test]
fn compare_op_parse() {
    assert_eq!(CompareOp::parse(">"), Some(CompareOp::Gt));
    assert_eq!(CompareOp::parse(">="), Some(CompareOp::Gte));
    assert_eq!(CompareOp::parse("<"), Some(CompareOp::Lt));
    assert_eq!(CompareOp::parse("<="), Some(CompareOp::Lte));
    assert_eq!(CompareOp::parse("="), Some(CompareOp::Eq));
    assert_eq!(CompareOp::parse("!="), Some(CompareOp::Neq));
    assert_eq!(CompareOp::parse("<>"), Some(CompareOp::Neq));
    assert_eq!(CompareOp::parse("LIKE"), None);
}
