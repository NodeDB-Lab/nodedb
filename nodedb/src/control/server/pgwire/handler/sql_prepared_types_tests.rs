use super::*;

#[test]
fn resolve_param_types_preserves_pg_widths_and_arrays() {
    let resolved = resolve_prepare_param_types(&[
        "INT".into(),
        "BIGINT".into(),
        "SMALLINT".into(),
        "REAL".into(),
        "DOUBLE PRECISION".into(),
        "INT[]".into(),
        "TEXT[]".into(),
        "NUMERIC(10, 2)".into(),
    ])
    .unwrap();
    assert_eq!(
        resolved,
        vec![
            Some(Type::INT4),
            Some(Type::INT8),
            Some(Type::INT2),
            Some(Type::FLOAT4),
            Some(Type::FLOAT8),
            Some(Type::INT4_ARRAY),
            Some(Type::TEXT_ARRAY),
            Some(Type::NUMERIC),
        ]
    );
}

#[test]
fn unknown_type_fails_with_42704() {
    let Err(pgwire::error::PgWireError::UserError(info)) =
        resolve_prepare_param_types(&["no_such_type".into()])
    else {
        panic!("expected 42704 error");
    };
    assert_eq!(info.code, "42704");
}
