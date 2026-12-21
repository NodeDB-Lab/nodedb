use nodedb_sql::TemporalScope;
use nodedb_sql::types::{BinaryOp, EngineType, SqlValue};

use super::*;

fn scan(alias: Option<&str>, projection: Vec<Projection>) -> SqlPlan {
    SqlPlan::Scan {
        collection: "orders".into(),
        alias: alias.map(str::to_string),
        engine: EngineType::DocumentStrict,
        filters: Vec::new(),
        projection,
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        window_functions: Vec::new(),
        temporal: TemporalScope::default(),
    }
}

fn expr_entry(alias: &str) -> Projection {
    Projection::Computed {
        expr: SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column {
                table: None,
                name: "n".into(),
            }),
            op: BinaryOp::Add,
            right: Box::new(SqlExpr::Literal(SqlValue::Int(1))),
        },
        alias: alias.into(),
    }
}

fn col_alias_entry(col: &str, alias: &str) -> Projection {
    Projection::Computed {
        expr: SqlExpr::Column {
            table: None,
            name: col.into(),
        },
        alias: alias.into(),
    }
}

#[test]
fn non_lateral_join_sides_never_trigger_lateral_rewrites() {
    for join_type in [
        JoinType::Semi,
        JoinType::AntiNullAware,
        JoinType::Anti,
        JoinType::ScalarCross,
    ] {
        let side = scan(None, vec![expr_entry("v")]);
        assert!(lateral_inner_tail(join_type, &side).is_none());
        let kept = lateral_inner_scan_all_fields(join_type, &side);
        assert!(matches!(kept, Cow::Borrowed(_)));
        let SqlPlan::Scan { projection, .. } = kept.as_ref() else {
            unreachable!()
        };
        assert_eq!(projection.len(), 1);
    }
}

#[test]
fn lateral_hash_inner_wraps_evaluated_and_clears_column_projections() {
    let evaluated = scan(Some("x"), vec![expr_entry("dbl")]);
    for join_type in [JoinType::Inner, JoinType::Left] {
        let tail = lateral_inner_tail(join_type, &evaluated)
            .expect("evaluated LATERAL inner must wrap in tail");
        assert!(matches!(
            tail,
            SqlPlan::Subquery { ref projection, .. }
                if projection.len() == 2 && matches!(projection[0], Projection::Star)
        ));

        let renamed_col = scan(Some("x"), vec![col_alias_entry("amount", "a")]);
        assert!(lateral_inner_tail(join_type, &renamed_col).is_none());
        let cleared = lateral_inner_scan_all_fields(join_type, &renamed_col);
        let SqlPlan::Scan { projection, .. } = cleared.as_ref() else {
            unreachable!()
        };
        assert!(projection.is_empty());
    }
}
