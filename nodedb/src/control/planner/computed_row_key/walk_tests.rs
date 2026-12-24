use nodedb_sql::TemporalScope;
use nodedb_sql::types::{BinaryOp, EngineType, JoinType, SortKey, SqlExpr, SqlValue};

use super::super::key::computed_row_key;
use super::*;

fn bare_scan(
    collection: &str,
    alias: Option<&str>,
    projection: Vec<Projection>,
    limit: Option<usize>,
) -> SqlPlan {
    SqlPlan::Scan {
        collection: collection.into(),
        alias: alias.map(str::to_string),
        engine: EngineType::DocumentStrict,
        filters: Vec::new(),
        projection,
        sort_keys: Vec::new(),
        limit,
        offset: 0,
        distinct: false,
        window_functions: Vec::new(),
        temporal: TemporalScope::default(),
    }
}

fn col(table: Option<&str>, name: &str) -> SqlExpr {
    SqlExpr::Column {
        table: table.map(str::to_string),
        name: name.into(),
    }
}

#[test]
fn semi_and_anti_joins_keep_aliased_right_join_keys() {
    for (join_type, alias, limit) in [
        (JoinType::Semi, None, Some(1)),
        (JoinType::Semi, Some("sub"), None),
        (JoinType::AntiNullAware, None, Some(1)),
    ] {
        let mut right = bare_scan(
            "w",
            alias,
            vec![Projection::Computed {
                expr: col(None, "id"),
                alias: "k".into(),
            }],
            limit,
        );
        if limit.is_some()
            && let SqlPlan::Scan { sort_keys, .. } = &mut right
        {
            sort_keys.push(SortKey {
                expr: col(None, "n"),
                ascending: false,
                nulls_first: false,
            });
        }
        let join = SqlPlan::Join {
            left: Box::new(bare_scan("w", None, Vec::new(), None)),
            right: Box::new(right),
            on: vec![("id".into(), "k".into())],
            join_type,
            condition: None,
            limit: None,
            projection: vec![Projection::Column("id".into())],
            filters: Vec::new(),
        };
        let rekeyed = rekey_statement_output(join);
        let SqlPlan::Join { on, .. } = rekeyed else {
            unreachable!()
        };
        assert_eq!(
            on,
            vec![("id".to_string(), "k".to_string())],
            "{join_type:?} must keep right join key 'k' untouched"
        );
    }
}

#[test]
fn lateral_hash_join_inner_still_rekeys_renamed_and_evaluated_entries() {
    let right = bare_scan(
        "orders",
        Some("x"),
        vec![
            Projection::Column("cust_id".into()),
            Projection::Computed {
                expr: col(None, "amount"),
                alias: "a".into(),
            },
            Projection::Computed {
                expr: SqlExpr::BinaryOp {
                    left: Box::new(col(None, "amount")),
                    op: BinaryOp::Mul,
                    right: Box::new(SqlExpr::Literal(SqlValue::Int(2))),
                },
                alias: "dbl".into(),
            },
        ],
        None,
    );
    let join = SqlPlan::Join {
        left: Box::new(bare_scan("users", Some("u"), Vec::new(), None)),
        right: Box::new(right),
        on: vec![("u.id".into(), "cust_id".into())],
        join_type: JoinType::Inner,
        condition: None,
        limit: None,
        projection: vec![
            Projection::Column("x.a".into()),
            Projection::Column("x.dbl".into()),
        ],
        filters: Vec::new(),
    };
    let rekeyed = rekey_statement_output(join);
    let expected_dbl_key = computed_row_key(2, "dbl");
    let SqlPlan::Join {
        right,
        on,
        projection,
        ..
    } = rekeyed
    else {
        unreachable!()
    };
    assert_eq!(on, vec![("u.id".to_string(), "cust_id".to_string())]);
    let SqlPlan::Scan {
        projection: inner_proj,
        ..
    } = right.as_ref()
    else {
        unreachable!()
    };
    assert!(matches!(
        &inner_proj[2],
        Projection::Computed { alias, .. } if *alias == expected_dbl_key
    ));
    assert!(matches!(
        &projection[0],
        Projection::Computed {
            expr: SqlExpr::Column { table: Some(t), name },
            alias,
        } if t == "x" && name == "amount" && alias == "a"
    ));
    assert!(matches!(
        &projection[1],
        Projection::Computed {
            expr: SqlExpr::Column { table: Some(t), name },
            alias,
        } if t == "x" && *name == expected_dbl_key && alias == "dbl"
    ));
}

#[test]
fn join_with_duplicate_computed_aliases_rekeys_each_entry() {
    let join = SqlPlan::Join {
        left: Box::new(SqlPlan::ConstantResult {
            columns: Vec::new(),
            values: Vec::new(),
            cast_types: Vec::new(),
            volatile: false,
        }),
        right: Box::new(bare_scan("items", None, Vec::new(), None)),
        on: Vec::new(),
        join_type: JoinType::ScalarCross,
        condition: None,
        limit: None,
        projection: vec![
            Projection::Computed {
                expr: SqlExpr::Literal(SqlValue::Bool(true)),
                alias: "exists".into(),
            },
            Projection::Computed {
                expr: SqlExpr::Literal(SqlValue::Bool(false)),
                alias: "exists".into(),
            },
        ],
        filters: Vec::new(),
    };
    let rekeyed = rekey_statement_output(join);
    let SqlPlan::Join { projection, .. } = rekeyed else {
        unreachable!()
    };
    assert!(matches!(
        &projection[0],
        Projection::Computed { alias, .. } if *alias == computed_row_key(0, "exists")
    ));
    assert!(matches!(
        &projection[1],
        Projection::Computed { alias, .. } if *alias == computed_row_key(1, "exists")
    ));
}

/// A tail with `t.*` over merged rows writes the renamed inner column under
/// its alias `w`, so an outer reader keeps the name `w`. Passing the inner key
/// on points the reader at `v`, which the tail's rows do not hold.
#[test]
fn a_tail_that_lists_a_lateral_column_carries_it_under_its_own_name() {
    let renamed = |table: Option<&str>| Projection::Computed {
        expr: col(table, "v"),
        alias: "w".into(),
    };
    let lateral = SqlPlan::Join {
        left: Box::new(bare_scan("o", None, Vec::new(), None)),
        right: Box::new(bare_scan("i", Some("l"), vec![renamed(None)], None)),
        on: vec![("k".into(), "k".into())],
        join_type: JoinType::Inner,
        condition: None,
        limit: None,
        projection: Vec::new(),
        filters: Vec::new(),
    };
    let tail = |input: SqlPlan, projection: Vec<Projection>| SqlPlan::Subquery {
        input: Box::new(input),
        filters: Vec::new(),
        projection,
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        offset: 0,
        distinct: false,
        limit: None,
    };
    let listed = tail(
        lateral,
        vec![
            Projection::QualifiedStar("o".into()),
            Projection::Column("l.w".into()),
        ],
    );
    let plan = rekey_statement_output(tail(listed, vec![Projection::Column("w".into())]));
    let SqlPlan::Subquery {
        input, projection, ..
    } = &plan
    else {
        unreachable!()
    };
    assert!(
        matches!(projection.as_slice(), [Projection::Column(name)] if name == "w"),
        "{projection:?}"
    );
    let SqlPlan::Subquery { projection, .. } = input.as_ref() else {
        unreachable!()
    };
    assert!(
        matches!(&projection[1], Projection::Computed { expr: SqlExpr::Column { name, .. }, alias }
            if name == "v" && alias == "w"),
        "{projection:?}"
    );
}
