use super::*;
use crate::engine::timeseries::continuous_agg::{AggregateExpr, RefreshPolicy};

fn column(name: &str, data_type: SqlDataType) -> ColumnInfo {
    derived(name, data_type)
}

#[test]
fn columns_follow_bucket_groups_and_outputs() {
    let expr = |function, source: &str, output: &str| AggregateExpr {
        function,
        source_column: source.into(),
        output_column: output.into(),
    };
    let def = ContinuousAggregateDef {
        name: "cpu_1m".into(),
        source: "cpu".into(),
        bucket_interval: "1m".into(),
        bucket_interval_ms: 60_000,
        group_by: vec!["host".into()],
        aggregates: vec![
            expr(AggFunction::Count, "*", "c"),
            expr(AggFunction::Sum, "load", "s"),
            expr(AggFunction::Avg, "load", "a"),
            expr(AggFunction::Max, "load", "m"),
        ],
        refresh_policy: RefreshPolicy::OnFlush,
        ..ContinuousAggregateDef::default()
    };
    let source = [
        column("ts", SqlDataType::Timestamp),
        column("host", SqlDataType::String),
        column("load", SqlDataType::Float64),
    ];
    let columns = relation_columns(&def, &source, Some("ts"));
    let shape: Vec<(&str, &SqlDataType)> = columns
        .iter()
        .map(|c| (c.name.as_str(), &c.data_type))
        .collect();
    assert_eq!(
        shape,
        vec![
            ("bucket", &SqlDataType::Timestamp),
            ("host", &SqlDataType::String),
            ("c", &SqlDataType::Int64),
            ("s", &SqlDataType::Float64),
            ("a", &SqlDataType::Float64),
            ("m", &SqlDataType::Float64),
        ]
    );
    assert!(!columns[0].nullable);
}

/// SUM over `smallint` or `integer` is `bigint`, over `bigint` numeric.
#[test]
fn integer_sums_take_the_postgres_type() {
    use nodedb_types::columnar::IntWidth;
    let expr = |source: &str, output: &str| AggregateExpr {
        function: AggFunction::Sum,
        source_column: source.into(),
        output_column: output.into(),
    };
    let def = ContinuousAggregateDef {
        name: "n_1m".into(),
        source: "n".into(),
        bucket_interval: "1m".into(),
        bucket_interval_ms: 60_000,
        aggregates: vec![expr("s", "ss"), expr("i", "si"), expr("b", "sb")],
        refresh_policy: RefreshPolicy::OnFlush,
        ..ContinuousAggregateDef::default()
    };
    let int = |name: &str, width: IntWidth| ColumnInfo {
        int_width: Some(width),
        ..column(name, SqlDataType::Int64)
    };
    let source = [
        column("ts", SqlDataType::Timestamp),
        int("s", IntWidth::I16),
        int("i", IntWidth::I32),
        int("b", IntWidth::I64),
    ];
    let columns = relation_columns(&def, &source, Some("ts"));
    let types: Vec<&SqlDataType> = columns[1..].iter().map(|c| &c.data_type).collect();
    assert_eq!(
        types,
        vec![
            &SqlDataType::Int64,
            &SqlDataType::Int64,
            &SqlDataType::Decimal(None)
        ]
    );
}
