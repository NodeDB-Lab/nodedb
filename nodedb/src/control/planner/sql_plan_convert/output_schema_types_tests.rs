use super::*;

fn types_map() -> HashMap<String, DdlColType> {
    let mut m = HashMap::new();
    m.insert("n".to_string(), DdlColType::Int8);
    m.insert("amount".to_string(), DdlColType::Float8);
    m.insert("label".to_string(), DdlColType::Text);
    m
}

fn column(name: &str) -> SqlExpr {
    SqlExpr::Column {
        table: None,
        name: name.to_string(),
    }
}

#[test]
fn computed_bare_column_uses_catalog_type() {
    let t = types_map();
    assert_eq!(infer_computed_expr_type(&column("n"), &t), DdlColType::Int8);
    assert_eq!(
        infer_computed_expr_type(&column("label"), &t),
        DdlColType::Text
    );
    // Unknown column falls back to Text.
    assert_eq!(
        infer_computed_expr_type(&column("missing"), &t),
        DdlColType::Text
    );
}

/// `time_bucket` takes the type of the column it buckets when that is an
/// instant or a `BIGINT`, in either argument order. Otherwise it is Text.
#[test]
fn time_bucket_keeps_its_column_type() {
    let mut t = types_map();
    t.insert("ts".to_string(), DdlColType::Timestamptz);
    let bucket = |args: Vec<SqlExpr>| SqlExpr::Function {
        name: "time_bucket".to_string(),
        args,
        distinct: false,
    };
    let interval = || SqlExpr::Literal(SqlValue::String("1 hour".into()));
    assert_eq!(
        infer_computed_expr_type(&bucket(vec![interval(), column("ts")]), &t),
        DdlColType::Timestamptz
    );
    assert_eq!(
        infer_computed_expr_type(&bucket(vec![column("n"), interval()]), &t),
        DdlColType::Int8
    );
    assert_eq!(
        infer_computed_expr_type(&bucket(vec![interval(), column("amount")]), &t),
        DdlColType::Text
    );
}

/// Math functions and arithmetic over integer and float operands take a
/// numeric type. A CASE takes its branches' one type.
#[test]
fn numeric_expressions_take_a_numeric_type() {
    let mut t = types_map();
    t.insert("price".to_string(), DdlColType::Numeric);
    let call = |name: &str, args: Vec<SqlExpr>| SqlExpr::Function {
        name: name.to_string(),
        args,
        distinct: false,
    };
    let binary = |left: SqlExpr, op: BinaryOp, right: SqlExpr| SqlExpr::BinaryOp {
        left: Box::new(left),
        op,
        right: Box::new(right),
    };
    let one = || SqlExpr::Literal(SqlValue::Int(1));
    // A float with a numeric is float8, in either order. Two numerics
    // are numeric.
    assert_eq!(
        infer_computed_expr_type(
            &binary(column("amount"), BinaryOp::Mul, column("price")),
            &t
        ),
        DdlColType::Float8
    );
    assert_eq!(
        infer_computed_expr_type(
            &binary(column("price"), BinaryOp::Sub, column("amount")),
            &t
        ),
        DdlColType::Float8
    );
    assert_eq!(
        infer_computed_expr_type(&binary(column("price"), BinaryOp::Add, column("price")), &t),
        DdlColType::Numeric
    );
    assert_eq!(
        infer_computed_expr_type(&binary(column("n"), BinaryOp::Mul, column("price")), &t),
        DdlColType::Numeric
    );
    // A float with an untyped operand is float8: the evaluator reads the
    // other operand as a float, or yields NULL.
    assert_eq!(
        infer_computed_expr_type(
            &binary(column("label"), BinaryOp::Add, column("amount")),
            &t
        ),
        DdlColType::Float8
    );
    assert_eq!(
        infer_computed_expr_type(&call("round", vec![column("amount"), one()]), &t),
        DdlColType::Float8
    );
    assert_eq!(
        infer_computed_expr_type(&call("round", vec![column("label"), one()]), &t),
        DdlColType::Text
    );
    // Math functions take PostgreSQL's result types.
    for (name, args, want) in [
        ("abs", vec![column("n")], DdlColType::Int8),
        ("abs", vec![column("price")], DdlColType::Numeric),
        ("ceil", vec![column("n")], DdlColType::Float8),
        ("floor", vec![column("price")], DdlColType::Numeric),
        ("round", vec![column("n")], DdlColType::Float8),
        ("round", vec![column("n"), one()], DdlColType::Numeric),
        ("round", vec![column("price"), one()], DdlColType::Numeric),
        ("sqrt", vec![column("price")], DdlColType::Numeric),
        ("sqrt", vec![column("n")], DdlColType::Float8),
        (
            "power",
            vec![column("price"), column("n")],
            DdlColType::Numeric,
        ),
        (
            "power",
            vec![column("price"), column("amount")],
            DdlColType::Float8,
        ),
        ("log", vec![column("n"), column("n")], DdlColType::Numeric),
        ("ln", vec![column("label")], DdlColType::Text),
        ("mod", vec![column("n"), column("n")], DdlColType::Int8),
    ] {
        assert_eq!(
            infer_computed_expr_type(&call(name, args), &t),
            want,
            "{name}"
        );
    }
    assert_eq!(
        infer_computed_expr_type(&binary(column("n"), BinaryOp::Add, one()), &t),
        DdlColType::Int8
    );
    assert_eq!(
        infer_computed_expr_type(&binary(column("amount"), BinaryOp::Div, column("n")), &t),
        DdlColType::Float8
    );
    assert_eq!(
        infer_computed_expr_type(&binary(column("n"), BinaryOp::Div, column("n")), &t),
        DdlColType::Int8
    );
    assert_eq!(
        infer_computed_expr_type(&binary(column("n"), BinaryOp::Mod, column("n")), &t),
        DdlColType::Int8
    );
    let case = SqlExpr::Case {
        operand: None,
        when_then: vec![(
            binary(column("n"), BinaryOp::Gt, one()),
            SqlExpr::Literal(SqlValue::String("many".into())),
        )],
        else_expr: Some(Box::new(SqlExpr::Literal(SqlValue::String("one".into())))),
    };
    assert_eq!(infer_computed_expr_type(&case, &t), DdlColType::Text);
    let mixed = SqlExpr::Case {
        operand: None,
        when_then: vec![(binary(column("n"), BinaryOp::Gt, one()), column("amount"))],
        else_expr: Some(Box::new(SqlExpr::Literal(SqlValue::Null))),
    };
    assert_eq!(infer_computed_expr_type(&mixed, &t), DdlColType::Float8);
}

#[test]
fn computed_comparison_is_bool() {
    let t = types_map();
    let expr = SqlExpr::BinaryOp {
        left: Box::new(column("n")),
        op: BinaryOp::Gt,
        right: Box::new(SqlExpr::Literal(SqlValue::Int(5))),
    };
    assert_eq!(infer_computed_expr_type(&expr, &t), DdlColType::Bool);
}

#[test]
fn computed_logical_and_not_are_bool() {
    let t = types_map();
    let and = SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::Literal(SqlValue::Bool(true))),
        op: BinaryOp::And,
        right: Box::new(SqlExpr::Literal(SqlValue::Bool(false))),
    };
    assert_eq!(infer_computed_expr_type(&and, &t), DdlColType::Bool);
    let not = SqlExpr::UnaryOp {
        op: UnaryOp::Not,
        expr: Box::new(SqlExpr::Literal(SqlValue::Bool(true))),
    };
    assert_eq!(infer_computed_expr_type(&not, &t), DdlColType::Bool);
}

#[test]
fn computed_string_function_and_concat_are_text() {
    let t = types_map();
    let upper = SqlExpr::Function {
        name: "upper".to_string(),
        args: vec![column("label")],
        distinct: false,
    };
    assert_eq!(infer_computed_expr_type(&upper, &t), DdlColType::Text);
    let concat = SqlExpr::BinaryOp {
        left: Box::new(column("label")),
        op: BinaryOp::Concat,
        right: Box::new(column("label")),
    };
    assert_eq!(infer_computed_expr_type(&concat, &t), DdlColType::Text);
    let bytea_concat = SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::Literal(SqlValue::Bytes(vec![0xde, 0xad]))),
        op: BinaryOp::Concat,
        right: Box::new(SqlExpr::Literal(SqlValue::Bytes(vec![0x01]))),
    };
    assert_eq!(
        infer_computed_expr_type(&bytea_concat, &t),
        DdlColType::Bytea
    );
}

#[test]
fn computed_numeric_and_bool_literals() {
    let t = types_map();
    assert_eq!(
        infer_computed_expr_type(&SqlExpr::Literal(SqlValue::Int(1)), &t),
        DdlColType::Int4
    );
    assert_eq!(
        infer_computed_expr_type(&SqlExpr::Literal(SqlValue::Int(i64::from(i32::MIN))), &t),
        DdlColType::Int4
    );
    assert_eq!(
        infer_computed_expr_type(
            &SqlExpr::Literal(SqlValue::Int(i64::from(i32::MAX) + 1)),
            &t
        ),
        DdlColType::Int8
    );
    assert_eq!(
        infer_computed_expr_type(&SqlExpr::Literal(SqlValue::Float(1.5)), &t),
        DdlColType::Float8
    );
    assert_eq!(
        infer_computed_expr_type(&SqlExpr::Literal(SqlValue::Bool(true)), &t),
        DdlColType::Bool
    );
    assert_eq!(
        infer_computed_expr_type(
            &SqlExpr::Literal(SqlValue::Decimal(rust_decimal::Decimal::new(15, 1))),
            &t
        ),
        DdlColType::Numeric
    );
    // A string literal has no certain non-TEXT wire type.
    assert_eq!(
        infer_computed_expr_type(&SqlExpr::Literal(SqlValue::String("x".to_string())), &t),
        DdlColType::Text
    );
}

fn agg(function: &str, arg: Option<SqlExpr>) -> AggregateExpr {
    AggregateExpr {
        function: function.to_string(),
        args: arg.into_iter().collect(),
        alias: function.to_string(),
        distinct: false,
        grouping_col_index: None,
        filter_text: None,
        arg_text: None,
    }
}

#[test]
fn count_star_is_int8() {
    let t = types_map();
    assert_eq!(
        infer_aggregate_type(&agg("count", Some(SqlExpr::Wildcard)), &t),
        DdlColType::Int8
    );
    assert_eq!(
        infer_aggregate_type(&agg("count", Some(column("n"))), &t),
        DdlColType::Int8
    );
}

#[test]
fn min_max_preserve_bare_column_type() {
    let t = types_map();
    assert_eq!(
        infer_aggregate_type(&agg("min", Some(column("n"))), &t),
        DdlColType::Int8
    );
    assert_eq!(
        infer_aggregate_type(&agg("max", Some(column("amount"))), &t),
        DdlColType::Float8
    );
    // An unresolvable argument stays Text.
    assert_eq!(
        infer_aggregate_type(&agg("min", Some(SqlExpr::Wildcard)), &t),
        DdlColType::Text
    );
    // A literal argument keeps its own type: `max(5)` is an integer.
    assert_eq!(
        infer_aggregate_type(&agg("max", Some(SqlExpr::Literal(SqlValue::Int(5)))), &t),
        DdlColType::Int4
    );
}

#[test]
fn sum_follows_the_postgres_result_type() {
    let t = types_map();
    assert_eq!(
        infer_aggregate_type(&agg("sum", Some(column("amount"))), &t),
        DdlColType::Float8
    );
    assert_eq!(
        infer_aggregate_type(&agg("avg", Some(column("amount"))), &t),
        DdlColType::Float8
    );
    // SUM over a bigint column is numeric. AVG over it is numeric.
    assert_eq!(
        infer_aggregate_type(&agg("sum", Some(column("n"))), &t),
        DdlColType::Numeric
    );
    let mut t = t;
    t.insert("i".to_string(), DdlColType::Int4);
    t.insert("s".to_string(), DdlColType::Int2);
    t.insert("price".to_string(), DdlColType::Numeric);
    for (arg, want) in [
        (column("i"), DdlColType::Int8),
        (column("s"), DdlColType::Int8),
        (column("price"), DdlColType::Numeric),
        (column("label"), DdlColType::Text),
        (column("missing"), DdlColType::Text),
        (
            SqlExpr::Cast {
                expr: Box::new(column("i")),
                to_type: "INTEGER".into(),
            },
            DdlColType::Int8,
        ),
    ] {
        assert_eq!(
            infer_aggregate_type(&agg("sum", Some(arg.clone())), &t),
            want,
            "{arg:?}"
        );
    }
    assert_eq!(
        infer_aggregate_type(&agg("avg", Some(column("n"))), &t),
        DdlColType::Numeric
    );
}

/// AVG takes its type from the argument's inferred type where the
/// run-time result type is certain, else `Text`.
#[test]
fn avg_type_follows_the_argument_type() {
    let mut t = types_map();
    t.insert("price".to_string(), DdlColType::Numeric);
    t.insert("ratio".to_string(), DdlColType::Float4);
    let avg = |arg: SqlExpr| infer_aggregate_type(&agg("avg", Some(arg)), &t);
    let one = || SqlExpr::Literal(SqlValue::Int(1));
    let add = |left: SqlExpr, right: SqlExpr| SqlExpr::BinaryOp {
        left: Box::new(left),
        op: BinaryOp::Add,
        right: Box::new(right),
    };
    assert_eq!(avg(column("ratio")), DdlColType::Float8);
    assert_eq!(avg(column("price")), DdlColType::Numeric);
    assert_eq!(avg(add(column("n"), one())), DdlColType::Numeric);
    // Float arithmetic yields float cells, so its AVG is float8.
    assert_eq!(avg(add(column("amount"), one())), DdlColType::Float8);
    // A schemaless field can hold integers or floats.
    assert_eq!(avg(column("missing")), DdlColType::Text);
    assert_eq!(avg(column("label")), DdlColType::Text);
    let case = SqlExpr::Case {
        operand: None,
        when_then: vec![(SqlExpr::Literal(SqlValue::Bool(true)), column("amount"))],
        else_expr: Some(Box::new(SqlExpr::Literal(SqlValue::Null))),
    };
    assert_eq!(avg(case), DdlColType::Float8);
    assert_eq!(
        infer_aggregate_type(&agg("avg_distinct", Some(column("n"))), &t),
        DdlColType::Numeric
    );
}

/// A cast yields its target type.
#[test]
fn cast_takes_its_target_type() {
    let t = types_map();
    let cast = |to_type: &str| SqlExpr::Cast {
        expr: Box::new(column("label")),
        to_type: to_type.to_string(),
    };
    for (to_type, want) in [
        ("SMALLINT", DdlColType::Int2),
        ("INTEGER", DdlColType::Int4),
        ("INT", DdlColType::Int4),
        ("BIGINT", DdlColType::Int8),
        ("DOUBLE PRECISION", DdlColType::Float8),
        ("NUMERIC(10,2)", DdlColType::Numeric),
        ("BOOLEAN", DdlColType::Bool),
        ("TEXT", DdlColType::Text),
        ("JSONB", DdlColType::Text),
    ] {
        assert_eq!(
            infer_computed_expr_type(&cast(to_type), &t),
            want,
            "{to_type}"
        );
    }
}

#[test]
fn unknown_aggregate_is_text() {
    let t = types_map();
    assert_eq!(
        infer_aggregate_type(&agg("string_agg", Some(column("label"))), &t),
        DdlColType::Text
    );
}

#[test]
fn qualified_column_in_join_map_never_falls_back_to_bare_type() {
    let mut map = HashMap::new();
    map.insert("e.score".to_string(), DdlColType::Int8);
    map.insert("score".to_string(), DdlColType::Int8);

    let h_score = SqlExpr::Column {
        table: Some("h".to_string()),
        name: "score".to_string(),
    };
    let e_score = SqlExpr::Column {
        table: Some("e".to_string()),
        name: "score".to_string(),
    };
    let x_score = SqlExpr::Column {
        table: Some("x".to_string()),
        name: "score".to_string(),
    };

    assert_eq!(
        infer_computed_expr_type_scoped(&h_score, ColumnTypes::join(&map)),
        DdlColType::Text
    );
    assert_eq!(
        infer_computed_expr_type_scoped(&e_score, ColumnTypes::join(&map)),
        DdlColType::Int8
    );
    assert_eq!(
        infer_computed_expr_type_scoped(&x_score, ColumnTypes::single(&map)),
        DdlColType::Int8
    );
}

#[test]
fn scalar_vector_spatial_and_fts_functions_report_typed_results() {
    let t = types_map();
    let call = |name: &str, args: Vec<SqlExpr>| SqlExpr::Function {
        name: name.to_string(),
        args,
        distinct: false,
    };
    assert_eq!(
        infer_computed_expr_type(
            &call(
                "coalesce",
                vec![column("n"), SqlExpr::Literal(SqlValue::Int(0))]
            ),
            &t,
        ),
        DdlColType::Int8
    );
    assert_eq!(
        infer_computed_expr_type(&call("length", vec![column("label")]), &t),
        DdlColType::Int8
    );
    for f in [
        "vector_distance",
        "ST_Distance",
        "bm25_score",
        "sparse_score",
        "rrf_score",
    ] {
        assert_eq!(
            infer_computed_expr_type(&call(f, vec![column("label")]), &t),
            DdlColType::Float8,
            "{f}"
        );
    }
    for f in ["ST_DWithin", "ST_Contains", "ST_Intersects", "ST_Within"] {
        assert_eq!(
            infer_computed_expr_type(&call(f, vec![column("label")]), &t),
            DdlColType::Bool,
            "{f}"
        );
    }
}

#[test]
fn conditional_functions_and_case_preserve_and_widen_safe_types() {
    let mut t = types_map();
    t.insert("ts".to_string(), DdlColType::Timestamp);
    t.insert("tstz".to_string(), DdlColType::Timestamptz);
    t.insert("price".to_string(), DdlColType::Numeric);
    t.insert("i4".to_string(), DdlColType::Int4);
    t.insert("u".to_string(), DdlColType::Uuid);

    let call = |name: &str, args: Vec<SqlExpr>| SqlExpr::Function {
        name: name.to_string(),
        args,
        distinct: false,
    };
    let ts_lit = SqlExpr::Literal(SqlValue::Timestamp(nodedb_types::NdbDateTime::from_micros(
        0,
    )));
    let tstz_lit = SqlExpr::Literal(SqlValue::Timestamptz(
        nodedb_types::NdbDateTime::from_micros(0),
    ));
    let uuid_lit = SqlExpr::Literal(SqlValue::Uuid(
        "00000000-0000-0000-0000-000000000000".to_string(),
    ));

    assert_eq!(
        infer_computed_expr_type(&call("coalesce", vec![column("ts"), ts_lit.clone()]), &t),
        DdlColType::Timestamp
    );
    assert_eq!(
        infer_computed_expr_type(&call("coalesce", vec![column("tstz"), tstz_lit]), &t),
        DdlColType::Timestamptz
    );
    assert_eq!(
        infer_computed_expr_type(&call("greatest", vec![column("ts"), column("tstz")]), &t),
        DdlColType::Timestamptz
    );
    assert_eq!(
        infer_computed_expr_type(
            &call(
                "least",
                vec![column("n"), SqlExpr::Literal(SqlValue::Int(0))]
            ),
            &t
        ),
        DdlColType::Int8
    );
    assert_eq!(
        infer_computed_expr_type(&call("coalesce", vec![column("u"), uuid_lit]), &t),
        DdlColType::Uuid
    );
    assert_eq!(
        infer_computed_expr_type(&call("nullif", vec![column("ts"), ts_lit]), &t),
        DdlColType::Timestamp
    );
    assert_eq!(
        infer_computed_expr_type(
            &call(
                "nullif",
                vec![SqlExpr::Literal(SqlValue::Null), column("ts")]
            ),
            &t
        ),
        DdlColType::Text
    );
    // A pair with no common type stays Text. Numbers widen as PostgreSQL does.
    assert_eq!(
        infer_computed_expr_type(&call("coalesce", vec![column("ts"), column("label")]), &t),
        DdlColType::Text
    );
    assert_eq!(
        infer_computed_expr_type(
            &call("coalesce", vec![column("price"), column("amount")]),
            &t
        ),
        DdlColType::Float8
    );
    assert_eq!(
        infer_computed_expr_type(&call("coalesce", vec![column("i4"), column("n")]), &t),
        DdlColType::Int8
    );
}
