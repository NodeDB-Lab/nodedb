use super::*;

#[test]
fn a_row_predicate_is_refused_and_rows_pass() {
    let rows = VectorWriteTargets::Surrogates(vec![Surrogate::new(3)]);
    assert_eq!(logged_rows("v", &rows).expect("rows"), &[Surrogate::new(3)]);
    let predicate = VectorWriteTargets::Predicate(Vec::new());
    assert!(logged_rows("v", &predicate).is_err());
}

#[test]
fn an_expression_is_refused_and_a_literal_passes() {
    let literal = [("n".to_string(), UpdateValue::Literal(vec![0x01]))];
    assert!(check_logged_patch("v", &literal).is_ok());
    let expression = [(
        "n".to_string(),
        UpdateValue::Expr(nodedb_query::expr::SqlExpr::Column("n".into())),
    )];
    assert!(check_logged_patch("v", &expression).is_err());
}
