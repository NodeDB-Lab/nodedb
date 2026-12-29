use super::*;

fn column(data_type: SqlDataType, is_primary_key: bool) -> ColumnInfo {
    ColumnInfo {
        name: "c".into(),
        data_type,
        nullable: true,
        is_primary_key,
        default: None,
        raw_type: None,
        int_width: None,
        float_width: None,
    }
}

fn name(t: OperandType) -> &'static str {
    match t {
        OperandType::Typed(t) => t.name,
        OperandType::Untyped => "untyped",
        OperandType::Unknown => "unknown",
    }
}

#[test]
fn literals_take_their_postgres_types() {
    assert_eq!(name(literal_type(&SqlValue::Int(5))), "integer");
    assert_eq!(name(literal_type(&SqlValue::Int(i64::MAX))), "bigint");
    assert_eq!(name(literal_type(&SqlValue::Bool(true))), "boolean");
    assert_eq!(
        name(literal_type(&SqlValue::Decimal(rust_decimal::Decimal::ONE))),
        "numeric"
    );
    assert_eq!(
        literal_type(&SqlValue::String("x".into())),
        OperandType::Untyped
    );
    assert_eq!(literal_type(&SqlValue::Null), OperandType::Unknown);
}

#[test]
fn declared_columns_take_their_declared_types() {
    assert_eq!(
        name(column_type(&column(SqlDataType::Int64, false))),
        "bigint"
    );
    assert_eq!(
        name(column_type(&column(SqlDataType::String, false))),
        "text"
    );
    assert_eq!(
        name(column_type(&column(SqlDataType::Timestamptz, false))),
        "timestamp with time zone"
    );
    assert_eq!(
        name(column_type(&column(SqlDataType::Json, false))),
        "unknown"
    );
}

/// A text primary key takes the `text` type like any other text column.
#[test]
fn a_text_primary_key_takes_the_text_type() {
    assert_eq!(
        name(column_type(&column(SqlDataType::String, true))),
        "text"
    );
    assert_eq!(
        name(column_type(&column(SqlDataType::Int64, true))),
        "bigint"
    );
}

#[test]
fn synthesized_schemaless_pk_is_unknown_while_explicit_text_pk_is_text() {
    use crate::resolver::columns::{ResolvedTable, TableScope};
    use crate::types::{CollectionInfo, EngineType};

    let scope_for = |engine: EngineType, raw_type: Option<&str>| {
        let info = CollectionInfo {
            name: "t".into(),
            engine,
            columns: vec![ColumnInfo {
                name: "id".into(),
                data_type: SqlDataType::String,
                nullable: false,
                is_primary_key: true,
                default: None,
                raw_type: raw_type.map(str::to_string),
                int_width: None,
                float_width: None,
            }],
            primary_key: Some("id".into()),
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: CollectionInfo::open_schema_for(engine),
            text_indexes: None,
            vector_indexes: None,
        };
        TableScope::single(ResolvedTable {
            name: info.name.clone(),
            alias: None,
            info,
        })
        .expect("single-relation scope")
    };
    let id_col = SqlExpr::Column {
        table: None,
        name: "id".into(),
    };

    let synth = scope_for(EngineType::DocumentSchemaless, None);
    assert_eq!(
        operand_type(&id_col, &ColumnScope::Relations(&synth)),
        OperandType::Unknown
    );

    let explicit_schemaless = scope_for(EngineType::DocumentSchemaless, Some("TEXT"));
    assert_eq!(
        name(operand_type(
            &id_col,
            &ColumnScope::Relations(&explicit_schemaless)
        )),
        "text"
    );

    let strict = scope_for(EngineType::DocumentStrict, None);
    assert_eq!(
        name(operand_type(&id_col, &ColumnScope::Relations(&strict))),
        "text"
    );
}

#[test]
fn casts_take_their_target_types() {
    assert_eq!(name(cast_target_type("TEXT")), "text");
    assert_eq!(name(cast_target_type("SMALLINT")), "smallint");
    assert_eq!(name(cast_target_type("NUMERIC(5,2)")), "numeric");
    assert_eq!(name(cast_target_type("BYTEA")), "bytea");
    assert_eq!(name(cast_target_type("GEOMETRY")), "unknown");
}

#[test]
fn expressions_take_the_type_their_operators_give() {
    let scope = ColumnScope::Unchecked;
    let lit = |v: SqlValue| Box::new(SqlExpr::Literal(v));
    let sum = SqlExpr::BinaryOp {
        left: lit(SqlValue::Float(1.5)),
        op: BinaryOp::Add,
        right: lit(SqlValue::Int(1)),
    };
    assert_eq!(name(operand_type(&sum, &scope)), "double precision");
    let cmp = SqlExpr::BinaryOp {
        left: lit(SqlValue::Int(1)),
        op: BinaryOp::Lt,
        right: lit(SqlValue::Int(2)),
    };
    assert_eq!(name(operand_type(&cmp, &scope)), "boolean");
    let concat = SqlExpr::BinaryOp {
        left: lit(SqlValue::String("a".into())),
        op: BinaryOp::Concat,
        right: lit(SqlValue::String("b".into())),
    };
    assert_eq!(name(operand_type(&concat, &scope)), "text");
    let mut bytea_concat = SqlExpr::BinaryOp {
        left: lit(SqlValue::Bytes(vec![0xde, 0xad])),
        op: BinaryOp::Concat,
        right: lit(SqlValue::String(r"\x01".into())),
    };
    assert_eq!(name(operand_type(&bytea_concat, &scope)), "bytea");
    crate::planner::compare_type::type_comparisons(&mut bytea_concat, &scope)
        .expect("bytea || untyped hex literal coerces");
    assert!(
        matches!(
            bytea_concat,
            SqlExpr::BinaryOp {
                op: BinaryOp::Concat,
                ref left,
                ref right,
            } if matches!(left.as_ref(), SqlExpr::Literal(SqlValue::Bytes(l)) if l == &[0xde, 0xad])
                && matches!(right.as_ref(), SqlExpr::Literal(SqlValue::Bytes(r)) if r == &[0x01])
        ),
        "expected bytea literal coercion, got {bytea_concat:?}"
    );
    let mut bad_bytea_concat = SqlExpr::BinaryOp {
        left: lit(SqlValue::Bytes(vec![0xde, 0xad])),
        op: BinaryOp::Concat,
        right: lit(SqlValue::String(r"\xzz".into())),
    };
    assert!(matches!(
        crate::planner::compare_type::type_comparisons(&mut bad_bytea_concat, &scope),
        Err(crate::SqlError::InvalidTextRepresentation {
            type_name: "bytea",
            ..
        })
    ));
    let column = SqlExpr::Column {
        table: None,
        name: "x".into(),
    };
    assert_eq!(operand_type(&column, &scope), OperandType::Unknown);
}

#[test]
fn case_type_widens_numeric_and_instant_branches() {
    let scope = ColumnScope::Unchecked;
    let case_of = |branches: Vec<SqlExpr>| SqlExpr::Case {
        operand: None,
        when_then: branches
            .into_iter()
            .map(|then| (SqlExpr::Literal(SqlValue::Bool(true)), then))
            .collect(),
        else_expr: None,
    };

    let int_to_bigint = case_of(vec![
        SqlExpr::Literal(SqlValue::Int(1)),
        SqlExpr::Literal(SqlValue::Int(i64::MAX)),
    ]);
    assert_eq!(name(operand_type(&int_to_bigint, &scope)), "bigint");

    let int_to_numeric = case_of(vec![
        SqlExpr::Literal(SqlValue::Int(1)),
        SqlExpr::Literal(SqlValue::Decimal(rust_decimal::Decimal::ONE)),
    ]);
    assert_eq!(name(operand_type(&int_to_numeric, &scope)), "numeric");

    let numeric_to_float = case_of(vec![
        SqlExpr::Literal(SqlValue::Decimal(rust_decimal::Decimal::ONE)),
        SqlExpr::Literal(SqlValue::Float(1.5)),
    ]);
    assert_eq!(
        name(operand_type(&numeric_to_float, &scope)),
        "double precision"
    );

    let ts_to_tstz = case_of(vec![
        SqlExpr::Literal(SqlValue::Timestamp(nodedb_types::NdbDateTime::from_micros(
            0,
        ))),
        SqlExpr::Literal(SqlValue::Timestamptz(
            nodedb_types::NdbDateTime::from_micros(0),
        )),
    ]);
    assert_eq!(
        name(operand_type(&ts_to_tstz, &scope)),
        "timestamp with time zone"
    );
}

#[test]
fn case_widens_branches_within_same_compare_class() {
    use crate::resolver::columns::{ResolvedTable, TableScope};
    use crate::types::{CollectionInfo, EngineType};

    let info = CollectionInfo {
        name: "t".into(),
        engine: EngineType::DocumentStrict,
        columns: vec![ColumnInfo {
            name: "r".into(),
            data_type: SqlDataType::Float64,
            nullable: true,
            is_primary_key: false,
            default: None,
            raw_type: None,
            int_width: None,
            float_width: Some(FloatWidth::F32),
        }],
        primary_key: None,
        has_auto_tier: false,
        indexes: Vec::new(),
        bitemporal: false,
        primary: nodedb_types::PrimaryEngine::Document,
        vector_primary: None,
        partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
        open_schema: CollectionInfo::open_schema_for(EngineType::DocumentStrict),
        text_indexes: None,
        vector_indexes: None,
    };
    let tables = TableScope::single(ResolvedTable {
        name: info.name.clone(),
        alias: None,
        info,
    })
    .expect("single-relation scope");
    let scope = ColumnScope::Relations(&tables);

    let cast = |ty: &str| SqlExpr::Cast {
        expr: Box::new(SqlExpr::Literal(SqlValue::String("1".into()))),
        to_type: ty.into(),
    };
    let real_col = || SqlExpr::Column {
        table: None,
        name: "r".into(),
    };
    let case_of = |branches: Vec<SqlExpr>, else_expr: Option<SqlExpr>| SqlExpr::Case {
        operand: None,
        when_then: branches
            .into_iter()
            .map(|then| (SqlExpr::Literal(SqlValue::Bool(true)), then))
            .collect(),
        else_expr: else_expr.map(Box::new),
    };

    assert_eq!(
        name(operand_type(
            &case_of(vec![cast("SMALLINT")], Some(cast("INTEGER"))),
            &scope,
        )),
        "integer"
    );
    assert_eq!(
        name(operand_type(
            &case_of(vec![cast("SMALLINT")], Some(cast("BIGINT"))),
            &scope,
        )),
        "bigint"
    );
    assert_eq!(
        name(operand_type(
            &case_of(vec![cast("INTEGER")], Some(cast("NUMERIC"))),
            &scope,
        )),
        "numeric"
    );
    assert_eq!(
        name(operand_type(
            &case_of(vec![cast("SMALLINT")], Some(cast("DOUBLE PRECISION"))),
            &scope,
        )),
        "double precision"
    );
    assert_eq!(
        name(operand_type(
            &case_of(vec![cast("NUMERIC")], Some(real_col())),
            &scope,
        )),
        "double precision"
    );
    assert_eq!(
        name(operand_type(
            &case_of(vec![real_col()], Some(real_col())),
            &scope,
        )),
        "real"
    );
    assert_eq!(
        name(operand_type(
            &case_of(vec![cast("TIMESTAMP")], Some(cast("TIMESTAMPTZ"))),
            &scope,
        )),
        "timestamp with time zone"
    );
    assert_eq!(
        name(operand_type(
            &case_of(
                vec![SqlExpr::Literal(SqlValue::Null), cast("SMALLINT")],
                Some(cast("NUMERIC")),
            ),
            &scope,
        )),
        "numeric"
    );
}

#[test]
fn min_max_and_array_literals_keep_their_operand_types() {
    use crate::planner::compare_type::type_comparisons;
    use crate::resolver::columns::{ResolvedTable, TableScope};
    use crate::types::{CollectionInfo, EngineType};

    let info = CollectionInfo {
        name: "t".into(),
        engine: EngineType::DocumentStrict,
        columns: vec![
            ColumnInfo {
                name: "ts".into(),
                ..column(SqlDataType::Timestamp, false)
            },
            ColumnInfo {
                name: "n".into(),
                ..column(SqlDataType::Int64, false)
            },
        ],
        primary_key: None,
        has_auto_tier: false,
        indexes: Vec::new(),
        bitemporal: false,
        primary: nodedb_types::PrimaryEngine::Document,
        vector_primary: None,
        partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
        open_schema: CollectionInfo::open_schema_for(EngineType::DocumentStrict),
        text_indexes: None,
        vector_indexes: None,
    };
    let tables = TableScope::single(ResolvedTable {
        name: info.name.clone(),
        alias: None,
        info,
    })
    .expect("single-relation scope");
    let scope = ColumnScope::Relations(&tables);

    let call = |fn_name: &str, args: Vec<SqlExpr>| SqlExpr::Function {
        name: fn_name.into(),
        args,
        distinct: false,
    };
    let ts_col = SqlExpr::Column {
        table: None,
        name: "ts".into(),
    };
    let n_col = SqlExpr::Column {
        table: None,
        name: "n".into(),
    };

    assert_eq!(
        name(operand_type(&call("max", vec![ts_col.clone()]), &scope)),
        "timestamp without time zone"
    );
    assert_eq!(
        name(operand_type(&call("min", vec![n_col.clone()]), &scope)),
        "bigint"
    );
    assert_eq!(
        operand_type(
            &call("min", vec![SqlExpr::Literal(SqlValue::String("x".into()))]),
            &scope
        ),
        OperandType::Unknown
    );
    let arr = SqlExpr::ArrayLiteral(vec![
        SqlExpr::Literal(SqlValue::Int(1)),
        SqlExpr::Literal(SqlValue::Int(2)),
    ]);
    assert_eq!(name(operand_type(&arr, &scope)), "anyarray");

    // `coalesce(max(ts), '2024-02-02')` coerces the untyped literal to Timestamp.
    let mut coalesced = call(
        "coalesce",
        vec![
            call("max", vec![ts_col]),
            SqlExpr::Literal(SqlValue::String("2024-02-02".into())),
        ],
    );
    type_comparisons(&mut coalesced, &scope).expect("coalesce(max(ts), literal) types");
    let SqlExpr::Function { args, .. } = coalesced else {
        panic!("expected coalesce call");
    };
    assert!(
        matches!(args.get(1), Some(SqlExpr::Literal(SqlValue::Timestamp(_)))),
        "expected Timestamp literal, got {:?}",
        args.get(1)
    );

    // `ARRAY[1, 2] = 1` is refused as an undefined operator.
    let mut bad_cmp = SqlExpr::BinaryOp {
        left: Box::new(arr.clone()),
        op: BinaryOp::Eq,
        right: Box::new(SqlExpr::Literal(SqlValue::Int(1))),
    };
    assert!(matches!(
        type_comparisons(&mut bad_cmp, &scope),
        Err(crate::error::SqlError::UndefinedOperator { .. })
    ));

    // `upper(ARRAY[1, 2])` is refused as an undefined function signature.
    let mut bad_fn = call("upper", vec![arr]);
    assert!(matches!(
        type_comparisons(&mut bad_fn, &scope),
        Err(crate::error::SqlError::UndefinedFunctionSignature { .. })
    ));
}

#[test]
fn mod_with_unknown_column_is_numeric_while_add_stays_unknown() {
    let scope = ColumnScope::Unchecked;
    let col = || {
        Box::new(SqlExpr::Column {
            table: None,
            name: "n".into(),
        })
    };
    let lit = |v: SqlValue| Box::new(SqlExpr::Literal(v));
    assert_eq!(
        name(operand_type(
            &SqlExpr::BinaryOp {
                left: col(),
                op: BinaryOp::Mod,
                right: lit(SqlValue::Int(2)),
            },
            &scope,
        )),
        "numeric"
    );
    assert_eq!(
        name(operand_type(
            &SqlExpr::BinaryOp {
                left: col(),
                op: BinaryOp::Mod,
                right: lit(SqlValue::Float(2.0)),
            },
            &scope,
        )),
        "double precision"
    );
    assert_eq!(
        operand_type(
            &SqlExpr::BinaryOp {
                left: col(),
                op: BinaryOp::Add,
                right: lit(SqlValue::Int(1)),
            },
            &scope,
        ),
        OperandType::Unknown
    );
}
