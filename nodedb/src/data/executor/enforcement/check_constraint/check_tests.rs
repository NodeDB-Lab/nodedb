use super::*;
use nodedb_physical::physical_plan::CheckConstraintWire;

#[test]
fn vector_map_view_matches_mixed_case_and_identity() {
    let checks = CompiledCheckConstraint::compile_all(&[
        CheckConstraintWire {
            name: "score_pos".into(),
            check_sql: "NEW.Score > 0".into(),
            membership: None,
        },
        CheckConstraintWire {
            name: "id_present".into(),
            check_sql: "NEW.id <> ''".into(),
            membership: None,
        },
    ]);
    let mut fields = HashMap::new();
    fields.insert("score".to_string(), Value::Integer(5));
    let identity = RowIdentity::from_user_key("doc-1");
    let view = VectorMapView {
        fields: &fields,
        identity_column: DEFAULT_IDENTITY_COLUMN,
        identity: Some(&identity),
    };
    assert!(
        check_constraints_on_row(
            &checks,
            &view,
            &CrsContext::builtin_only(),
            &CheckSubqueries::Unresolved
        )
        .is_ok()
    );

    fields.insert("score".to_string(), Value::Integer(0));
    let view_bad = VectorMapView {
        fields: &fields,
        identity_column: DEFAULT_IDENTITY_COLUMN,
        identity: Some(&identity),
    };
    assert!(
        check_constraints_on_row(
            &checks,
            &view_bad,
            &CrsContext::builtin_only(),
            &CheckSubqueries::Unresolved
        )
        .is_err()
    );
}
