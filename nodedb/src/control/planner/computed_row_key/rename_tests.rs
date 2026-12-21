use super::*;
use nodedb_sql::types::{CompareOp, SqlValue};

fn keys() -> RowKeys {
    vec![("a".to_string(), "\u{0}0:a".to_string())]
}

#[test]
fn a_projected_column_reads_the_key_under_its_name() {
    let keys = keys();
    let renamer = Renamer {
        source: Source::Only,
        keys: &keys,
    };
    let mut projection = vec![
        Projection::Column("s.a".into()),
        Projection::Column("b".into()),
    ];
    renamer.projection(&mut projection);
    assert!(matches!(
        &projection[0],
        Projection::Computed { expr: SqlExpr::Column { name, .. }, alias }
            if name == "\u{0}0:a" && alias == "a"
    ));
    assert!(matches!(&projection[1], Projection::Column(name) if name == "b"));
}

#[test]
fn a_named_source_renames_only_its_own_references() {
    let keys = keys();
    let renamer = Renamer {
        source: Source::Named("s"),
        keys: &keys,
    };
    let mut filters = vec![
        Filter {
            expr: FilterExpr::Comparison {
                field: "s.a".into(),
                op: CompareOp::Gt,
                value: SqlValue::Int(1),
            },
        },
        Filter {
            expr: FilterExpr::IsNull {
                field: "t.a".into(),
            },
        },
    ];
    renamer.filters(&mut filters);
    assert!(matches!(
        &filters[0].expr,
        FilterExpr::Comparison { field, .. } if field == "s.\u{0}0:a"
    ));
    assert!(matches!(&filters[1].expr, FilterExpr::IsNull { field } if field == "t.a"));
}
