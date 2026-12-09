// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::parser::statement::parse_sql;
use crate::resolver::columns::ResolvedTable;
use nodedb_types::columnar::IntWidth;
use nodedb_types::datetime::NdbDateTime;

/// `2020-03-05T10:00:00Z` as microseconds since the Unix epoch.
const EARLY_MICROS: i64 = 1_583_402_400_000_000;

fn column(name: &str, data_type: SqlDataType) -> ColumnInfo {
    ColumnInfo {
        name: name.to_string(),
        data_type,
        nullable: true,
        is_primary_key: false,
        default: None,
        raw_type: None,
        int_width: None,
        float_width: None,
    }
}

/// `(id INT PRIMARY KEY, n INT, at TIMESTAMP, s SMALLINT)` on the
/// schemaless engine, the engine that stores the planner's value verbatim.
fn target() -> CollectionInfo {
    let mut id = column("id", SqlDataType::Int64);
    id.is_primary_key = true;
    let mut small = column("s", SqlDataType::Int64);
    small.int_width = Some(IntWidth::I16);
    CollectionInfo {
        name: "t".into(),
        engine: EngineType::DocumentSchemaless,
        columns: vec![
            id,
            column("n", SqlDataType::Int64),
            column("at", SqlDataType::Timestamp),
            small,
        ],
        primary_key: Some("id".into()),
        has_auto_tier: false,
        indexes: Vec::new(),
        bitemporal: false,
        primary: nodedb_types::PrimaryEngine::Document,
        vector_primary: None,
        partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
        open_schema: CollectionInfo::open_schema_for(EngineType::DocumentSchemaless),
        text_indexes: None,
        vector_indexes: None,
    }
}

/// Plan the first WHEN clause of `MERGE INTO t t USING t s ON t.id = s.id
/// <when>`.
fn action(when: &str) -> Result<MergePlanAction> {
    let sql = format!("MERGE INTO t t USING t s ON t.id = s.id {when}");
    let statements = parse_sql(&sql)?;
    let ast::Statement::Merge(merge) = &statements[0] else {
        panic!("expected a MERGE statement");
    };
    let target = target();
    let relation = |alias: &str| ResolvedTable {
        name: "t".into(),
        alias: Some(alias.into()),
        info: target.clone(),
    };
    let target_scope = TableScope::single(relation("t"))?;
    let mut scope = TableScope::new();
    scope.add(relation("t"))?;
    scope.add_qualified_only(relation("s"))?;
    convert_merge_action(
        &merge.clauses[0].action,
        &scope,
        &target_scope,
        &target,
        &crate::valid_time::test_catalog::Catalog(Vec::new()),
    )
}

fn literal(expr: &SqlExpr) -> SqlValue {
    match expr {
        SqlExpr::Literal(value) => value.clone(),
        other => panic!("expected a literal, got {other:?}"),
    }
}

/// The INSERT arm coerces each literal to its bound column's declared
/// type and leaves a source column reference untouched.
#[test]
fn insert_arm_literals_take_the_declared_column_types() {
    let action =
        action("WHEN NOT MATCHED THEN INSERT (id, n, at) VALUES (s.id, '1', 1583402400000)")
            .expect("plans");
    let MergePlanAction::Insert { columns, values } = action else {
        panic!("expected an INSERT action, got {action:?}");
    };
    assert_eq!(columns, vec!["id", "n", "at"]);
    assert!(
        matches!(values[0], SqlExpr::Column { .. }),
        "a source reference stays an expression: {:?}",
        values[0]
    );
    assert_eq!(literal(&values[1]), SqlValue::Int(1));
    assert_eq!(
        literal(&values[2]),
        SqlValue::Timestamp(NdbDateTime::from_micros(EARLY_MICROS))
    );
}

/// The UPDATE arm coerces its literals the same way.
#[test]
fn update_arm_literals_take_the_declared_column_types() {
    let action = action("WHEN MATCHED THEN UPDATE SET n = '2', at = 1583402400000").expect("plans");
    let MergePlanAction::Update { assignments } = action else {
        panic!("expected an UPDATE action, got {action:?}");
    };
    assert_eq!(literal(&assignments[0].1), SqlValue::Int(2));
    assert_eq!(
        literal(&assignments[1].1),
        SqlValue::Timestamp(NdbDateTime::from_micros(EARLY_MICROS))
    );
}

/// A negated constant folds and coerces on both arms. An expression that
/// reads a row stays for the Data Plane.
#[test]
fn negated_constants_fold_and_row_reads_stay() {
    let planned = action("WHEN MATCHED THEN UPDATE SET n = -2.0, s = n + 1").expect("plans");
    let MergePlanAction::Update { assignments } = planned else {
        panic!("expected an UPDATE action, got {planned:?}");
    };
    assert_eq!(literal(&assignments[0].1), SqlValue::Int(-2));
    assert!(
        matches!(assignments[1].1, SqlExpr::BinaryOp { .. }),
        "{:?}",
        assignments[1].1
    );

    let planned =
        action("WHEN NOT MATCHED THEN INSERT (id, n) VALUES (s.id, -3.0)").expect("plans");
    let MergePlanAction::Insert { values, .. } = planned else {
        panic!("expected an INSERT action, got {planned:?}");
    };
    assert_eq!(literal(&values[1]), SqlValue::Int(-3));
}

/// A literal the column cannot hold is refused on both arms. Text into
/// INT is invalid text for the type, as in PostgreSQL. A boolean into
/// TIMESTAMP and an integer past the declared SMALLINT width name the
/// column.
#[test]
fn a_literal_the_column_cannot_hold_is_refused_naming_the_column() {
    let err = action("WHEN NOT MATCHED THEN INSERT (id, n) VALUES (s.id, 'abc')")
        .expect_err("'abc' does not fit INT");
    assert!(
        matches!(
            err,
            SqlError::InvalidTextRepresentation {
                type_name: "integer",
                ref text,
            } if text == "abc"
        ),
        "{err}"
    );

    let err = action("WHEN MATCHED THEN UPDATE SET at = true").expect_err("true is not an instant");
    assert!(err.to_string().contains("'at'"), "{err}");

    let err = action("WHEN NOT MATCHED THEN INSERT (id, s) VALUES (s.id, 999999)")
        .expect_err("999999 does not fit SMALLINT");
    assert!(
        matches!(err, SqlError::IntegerOutOfRange { ref column, .. } if column == "s"),
        "{err}"
    );
}

/// The primary key keeps its literal as written on both arms, like every
/// `VALUES` and `SET` path.
#[test]
fn the_primary_key_literal_is_exempt() {
    let action = action("WHEN NOT MATCHED THEN INSERT (id, n) VALUES ('7', 1)").expect("plans");
    let MergePlanAction::Insert { values, .. } = action else {
        panic!("expected an INSERT action, got {action:?}");
    };
    assert_eq!(literal(&values[0]), SqlValue::String("7".into()));
}

/// A column-less INSERT arm binds to the declared column order, so its
/// literals still find their declared types.
#[test]
fn a_column_less_insert_arm_binds_positionally() {
    let planned =
        action("WHEN NOT MATCHED THEN INSERT VALUES (s.id, '3', 1583402400000)").expect("plans");
    let MergePlanAction::Insert { columns, values } = planned else {
        panic!("expected an INSERT action, got {planned:?}");
    };
    assert_eq!(columns, vec!["id", "n", "at"]);
    assert_eq!(literal(&values[1]), SqlValue::Int(3));
    assert_eq!(
        literal(&values[2]),
        SqlValue::Timestamp(NdbDateTime::from_micros(EARLY_MICROS))
    );

    let err = action("WHEN NOT MATCHED THEN INSERT VALUES (1, 2, 3, 4, 5)")
        .expect_err("more values than declared columns");
    assert!(
        matches!(err, SqlError::InsertColumnArityMismatch { .. }),
        "{err}"
    );
}

#[test]
fn do_nothing_plans_as_a_no_op_arm() {
    let planned = action("WHEN MATCHED THEN DO NOTHING").expect("plans");
    assert!(matches!(planned, MergePlanAction::DoNothing), "{planned:?}");
}

/// Forms the planner cannot honour are refused, never planned with a
/// clause dropped.
#[test]
fn unsupported_arm_forms_are_refused() {
    for when in [
        "WHEN MATCHED THEN UPDATE SET n = 1 WHERE s.n > 0",
        "WHEN MATCHED THEN UPDATE SET n = 1 DELETE WHERE s.n > 0",
        "WHEN MATCHED THEN UPDATE SET *",
        "WHEN NOT MATCHED THEN INSERT *",
    ] {
        let Err(err) = action(when) else {
            panic!("{when} must be refused");
        };
        assert!(matches!(err, SqlError::Unsupported { .. }), "{when}: {err}");
    }
}
