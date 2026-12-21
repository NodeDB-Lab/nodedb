use super::*;
use nodedb_sql::types::SqlValue;

#[test]
fn computed_join_projection_rejects_mixed_wildcards() {
    let projection = vec![
        Projection::Star,
        Projection::Computed {
            expr: SqlExpr::Literal(SqlValue::Int(1)),
            alias: "one".into(),
        },
    ];
    assert!(matches!(
        serialize_join_computed_projection(&projection),
        Err(crate::Error::Internal { .. })
    ));
}

fn renamed(column: &str, alias: &str) -> Projection {
    Projection::Computed {
        expr: SqlExpr::Column {
            table: None,
            name: column.into(),
        },
        alias: alias.into(),
    }
}

/// `SELECT *, a FROM t` keeps every stored column, not `a` alone.
#[test]
fn a_star_keeps_every_stored_column() {
    let projection = vec![Projection::Star, Projection::Column("a".into())];
    assert!(extract_projection_names(&projection, &[]).is_empty());
    let named = vec![Projection::Column("a".into())];
    assert_eq!(extract_projection_names(&named, &[]), ["a"]);
}

/// Beside a star, a renamed column is read from the stored row. An
/// evaluated entry is still serialized.
#[test]
fn a_renamed_column_beside_a_star_is_not_evaluated() {
    let projection = vec![renamed("a", "x"), Projection::Star];
    let bytes = extract_computed_columns(&projection, &[], false).expect("serialize");
    assert!(bytes.is_empty());

    let projection = vec![
        renamed("a", "x"),
        Projection::Computed {
            expr: SqlExpr::Literal(SqlValue::Int(1)),
            alias: "one".into(),
        },
        Projection::Star,
    ];
    let bytes = extract_computed_columns(&projection, &[], false).expect("serialize");
    let computed: Vec<crate::bridge::expr_eval::ComputedColumn> =
        zerompk::from_msgpack(&bytes).expect("decode");
    assert_eq!(computed.len(), 1);
    assert_eq!(computed[0].alias, "one");

    let named = vec![renamed("a", "x")];
    let bytes = extract_computed_columns(&named, &[], false).expect("serialize");
    assert!(!bytes.is_empty());
}

#[test]
fn duplicate_output_alias_omits_colliding_computed_columns_and_keeps_sources() {
    let proj = vec![renamed("a", "x"), renamed("b", "x")];
    let computed = extract_computed_columns(&proj, &[], false).expect("serialize");
    assert!(
        computed.is_empty(),
        "colliding bare-column aliases must not emit overwriting ComputedColumn entries"
    );
    assert_eq!(extract_projection_names(&proj, &[]), vec!["a", "b"]);
}

#[test]
fn alias_colliding_with_bare_column_keeps_both_sources() {
    let proj = vec![Projection::Column("x".into()), renamed("a", "x")];
    let computed = extract_computed_columns(&proj, &[], false).expect("serialize");
    assert!(computed.is_empty());
    assert_eq!(extract_projection_names(&proj, &[]), vec!["x", "a"]);
}

#[test]
fn colliding_join_aliases_emit_qualified_pass_throughs() {
    let left = Projection::Computed {
        expr: SqlExpr::Column {
            table: Some("l".into()),
            name: "a".into(),
        },
        alias: "x".into(),
    };
    let right = Projection::Computed {
        expr: SqlExpr::Column {
            table: Some("r".into()),
            name: "b".into(),
        },
        alias: "x".into(),
    };
    let computed_expr = Projection::Computed {
        expr: SqlExpr::Literal(SqlValue::Int(1)),
        alias: "y".into(),
    };
    let proj = vec![left, right, computed_expr];

    let join_specs = extract_join_projection_specs(&proj);
    assert_eq!(
        join_specs,
        vec![
            JoinProjection {
                source: "l.a".into(),
                output: "l.a".into()
            },
            JoinProjection {
                source: "r.b".into(),
                output: "r.b".into()
            },
        ]
    );

    let bytes = serialize_join_computed_projection(&proj).expect("serialize join");
    let computed: Vec<crate::bridge::expr_eval::ComputedColumn> =
        zerompk::from_msgpack(&bytes).expect("decode");
    let aliases: Vec<&str> = computed.iter().map(|c| c.alias.as_str()).collect();
    assert_eq!(aliases, vec!["l.a", "r.b", "y"]);
}
