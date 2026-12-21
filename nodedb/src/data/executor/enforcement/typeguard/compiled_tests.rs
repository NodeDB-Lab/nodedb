use super::*;

/// Every clause a guard declares is parsed once, at compile.
#[test]
fn compile_parses_every_clause_once() {
    let def = TypeGuardFieldDef {
        field: "slug".to_string(),
        type_expr: "STRING".to_string(),
        required: true,
        check_expr: Some("slug <> ''".to_string()),
        default_expr: None,
        value_expr: Some("LOWER(title)".to_string()),
    };
    let compiled = CompiledTypeGuard::compile("c", &def);
    assert_eq!(compiled.field, "slug");
    assert!(compiled.required);
    let clauses = compiled.clauses().expect("the guard parses");
    assert!(clauses.check.is_some());
    assert!(clauses.value.is_some());
    assert!(clauses.default.is_none());
}

/// A type the engine cannot resolve is kept as a violation naming the
/// field, reported by every write the guard judges.
#[test]
fn an_invalid_type_expression_is_a_violation() {
    let def = TypeGuardFieldDef {
        field: "x".to_string(),
        type_expr: "NOTATYPE".to_string(),
        required: false,
        check_expr: None,
        default_expr: None,
        value_expr: None,
    };
    let compiled = CompiledTypeGuard::compile("c", &def);
    let error = compiled.clauses().expect_err("NOTATYPE is no type");
    assert!(matches!(
        error,
        ErrorCode::TypeGuardViolation { ref detail, .. } if detail.contains("'x'")
    ));
    assert!(compiled.has_check());
}
