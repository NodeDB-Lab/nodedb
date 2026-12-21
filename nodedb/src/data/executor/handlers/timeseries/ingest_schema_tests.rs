use super::*;
use crate::engine::timeseries::columnar_memtable::{ColumnarSchema, TimeKind};

#[test]
fn a_declared_schema_takes_the_undeclared_columns_of_its_first_batch() {
    let mut schema = ColumnarSchema {
        columns: vec![("ts".into(), ColumnType::Timestamp(TimeKind::Millis))],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto],
    };
    let parsed = ilp::parse_batch("m,host=a value=\"a\",n=2i 1000000000")
        .expect("parse line")
        .into_lines();
    extend_with_undeclared(&mut schema, &parsed);
    assert_eq!(
        schema.columns,
        vec![
            ("ts".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("host".into(), ColumnType::Symbol),
            // A string field is text, never a series dimension.
            ("value".into(), ColumnType::Text),
            ("n".into(), ColumnType::Int64),
        ]
    );
    assert_eq!(schema.codecs.len(), schema.columns.len());
}
