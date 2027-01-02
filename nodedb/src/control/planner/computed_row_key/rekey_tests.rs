use super::*;
use nodedb_sql::types::SqlValue;

fn column(name: &str) -> SqlExpr {
    SqlExpr::Column {
        table: None,
        name: name.into(),
    }
}

fn plus_one(name: &str) -> SqlExpr {
    SqlExpr::BinaryOp {
        left: Box::new(column(name)),
        op: nodedb_sql::types::BinaryOp::Add,
        right: Box::new(SqlExpr::Literal(SqlValue::Int(1))),
    }
}

/// Beside a star an evaluated entry takes the internal key. A renamed
/// column keeps its alias. A bare sort key on the alias's name reads the
/// stored column, so it keeps its name.
#[test]
fn a_star_rekeys_evaluated_entries() {
    let mut projection = vec![
        Projection::Computed {
            expr: plus_one("b"),
            alias: "a".into(),
        },
        Projection::Computed {
            expr: column("b"),
            alias: "x".into(),
        },
        Projection::Star,
    ];
    let mut sort_keys = vec![SortKey {
        expr: column("a"),
        ascending: true,
        nulls_first: false,
    }];
    let keys = rekey_projection(&mut projection, &mut [], &mut sort_keys);
    let key = computed_row_key(0, "a");
    assert_eq!(keys, vec![("a".to_string(), key.clone())]);
    assert!(matches!(&projection[0], Projection::Computed { alias, .. } if *alias == key));
    assert!(matches!(&projection[1], Projection::Computed { alias, .. } if alias == "x"));
    assert!(matches!(&sort_keys[0].expr, SqlExpr::Column { name, .. } if name == "a"));
}

/// A sort key on a window's alias follows the window's key.
#[test]
fn a_window_sort_key_follows_its_window() {
    let mut projection = vec![
        Projection::Computed {
            expr: SqlExpr::Function {
                name: "row_number".into(),
                args: Vec::new(),
                distinct: false,
            },
            alias: "rn".into(),
        },
        Projection::Star,
    ];
    let mut windows = vec![WindowSpec {
        function: "row_number".into(),
        args: Vec::new(),
        partition_by: Vec::new(),
        order_by: Vec::new(),
        alias: "rn".into(),
        frame: nodedb_query::WindowFrame::default(),
    }];
    let mut sort_keys = vec![SortKey {
        expr: column("rn"),
        ascending: true,
        nulls_first: false,
    }];
    rekey_projection(&mut projection, &mut windows, &mut sort_keys);
    let key = computed_row_key(0, "rn");
    assert_eq!(windows[0].alias, key);
    assert!(matches!(&sort_keys[0].expr, SqlExpr::Column { name, .. } if *name == key));
}

/// An evaluated entry that shares its output name with another entry
/// takes its own key without a star. The other entry keeps its name.
#[test]
fn a_shared_output_name_rekeys_the_evaluated_entry() {
    let mut projection = vec![
        Projection::Column("a".into()),
        Projection::Computed {
            expr: plus_one("b"),
            alias: "a".into(),
        },
    ];
    let keys = rekey_projection(&mut projection, &mut [], &mut []);
    let key = computed_row_key(1, "a");
    assert_eq!(keys, vec![("a".to_string(), key.clone())]);
    assert!(matches!(&projection[0], Projection::Column(name) if name == "a"));
    assert!(matches!(&projection[1], Projection::Computed { alias, .. } if *alias == key));
}

/// Without a star nothing meets a stored column, so nothing moves.
#[test]
fn a_named_projection_keeps_its_aliases() {
    let mut projection = vec![Projection::Computed {
        expr: plus_one("b"),
        alias: "a".into(),
    }];
    assert!(rekey_projection(&mut projection, &mut [], &mut []).is_empty());
    assert!(matches!(&projection[0], Projection::Computed { alias, .. } if alias == "a"));
}

/// An evaluated inner entry writes under its own key without a star.
#[test]
fn a_lateral_inner_entry_takes_its_own_key() {
    let mut projection = vec![
        Projection::Computed {
            expr: plus_one("amount"),
            alias: "amount".into(),
        },
        Projection::Column("cust_id".into()),
    ];
    let keys = rekey_lateral_inner(&mut projection);
    let key = computed_row_key(0, "amount");
    assert_eq!(keys, vec![("amount".to_string(), key.clone())]);
    assert!(matches!(&projection[0], Projection::Computed { alias, .. } if *alias == key));
    // A second walk keeps the key.
    assert_eq!(rekey_lateral_inner(&mut projection), keys);
}

#[test]
fn a_lateral_rename_maps_its_output_to_its_source() {
    let projection = vec![
        Projection::Computed {
            expr: SqlExpr::Column {
                table: Some("x".into()),
                name: "id".into(),
            },
            alias: "eid".into(),
        },
        Projection::Column("x.k".into()),
    ];
    assert_eq!(
        lateral_renames(&projection),
        vec![("eid".to_string(), "id".to_string())]
    );
}

/// An evaluated entry leaves the column another entry reads in place, for a
/// renamed column and for a second expression.
#[test]
fn an_alias_that_hides_a_read_column_is_rekeyed() {
    for reader in [column("a"), plus_one("a")] {
        let mut projection = vec![
            Projection::Computed {
                expr: plus_one("b"),
                alias: "a".into(),
            },
            Projection::Computed {
                expr: reader,
                alias: "z".into(),
            },
        ];
        let keys = rekey_projection(&mut projection, &mut [], &mut []);
        assert_eq!(
            keys.first(),
            Some(&("a".to_string(), computed_row_key(0, "a")))
        );
    }
}

/// An alias that only its own expression reads, or that no entry reads,
/// keeps its name.
#[test]
fn an_alias_that_hides_no_read_column_keeps_its_name() {
    let mut projection = vec![
        Projection::Computed {
            expr: plus_one("a"),
            alias: "a".into(),
        },
        Projection::Computed {
            expr: column("b"),
            alias: "z".into(),
        },
    ];
    assert!(rekey_projection(&mut projection, &mut [], &mut []).is_empty());
}

/// The column of a named relation that shares its name has a row key already.
/// A second key around it would show the first one as the column name.
#[test]
fn the_key_of_a_relation_column_is_kept() {
    let keys = [0, 1].map(|position| nodedb_query::expr::relation_row_key(position, "a"));
    let mut projection = vec![
        Projection::Computed {
            expr: column("a"),
            alias: keys[0].clone(),
        },
        Projection::Computed {
            expr: plus_one("b"),
            alias: keys[1].clone(),
        },
    ];
    assert!(rekey_projection(&mut projection, &mut [], &mut []).is_empty());
    projection.push(Projection::Star);
    assert!(rekey_projection(&mut projection, &mut [], &mut []).is_empty());
    for (item, key) in projection.iter().zip(&keys) {
        assert!(matches!(item, Projection::Computed { alias, .. } if alias == key));
    }
}
