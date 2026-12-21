use nodedb_types::columnar::ColumnDef;

use super::*;

fn schema() -> ColumnarSchema {
    ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("name", ColumnType::String),
    ])
    .expect("valid")
}

fn filter(field: &str, op: FilterOp, value: Value) -> ScanFilter {
    ScanFilter {
        field: field.into(),
        op,
        value,
        clauses: Vec::new(),
        expr: None,
    }
}

#[test]
fn only_integer_comparisons_of_int64_columns_lower() {
    let lowered = block_predicates(
        &schema(),
        &[
            filter("id", FilterOp::Gte, Value::Integer(5)),
            filter("id", FilterOp::Ne, Value::Integer(5)),
            filter("id", FilterOp::Gt, Value::Float(5.5)),
            filter("name", FilterOp::Eq, Value::String("a".into())),
            filter("t.id", FilterOp::Eq, Value::Integer(1)),
        ],
        &[filter("id", FilterOp::Lt, Value::Integer(9))],
    );
    assert_eq!(lowered.len(), 2);
    assert!(lowered.iter().all(|p| p.col_idx == 0));
}
