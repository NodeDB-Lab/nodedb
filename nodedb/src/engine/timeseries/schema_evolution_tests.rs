use super::super::columnar_memtable::TimeKind;
use super::*;

const MILLIS: ColumnType = ColumnType::Timestamp(TimeKind::Millis);

fn partition_schema() -> ColumnarSchema {
    ColumnarSchema {
        columns: vec![
            ("timestamp".into(), MILLIS),
            ("cpu".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 2],
    }
}

#[test]
fn a_partition_takes_each_added_column_with_its_fill() {
    let mut schema = partition_schema();
    let mut columns = vec![
        Some(ColumnData::Timestamp(vec![1000, 2000])),
        Some(ColumnData::Float64(vec![0.5, 0.7])),
    ];
    let mut dicts = HashMap::new();
    let added = [
        AddedTsColumn {
            name: "level".into(),
            col_type: ColumnType::Int64,
            fill: ColumnValue::Int64(5),
        },
        AddedTsColumn {
            name: "zone".into(),
            col_type: ColumnType::Text,
            fill: ColumnValue::Symbol("north".into()),
        },
        AddedTsColumn {
            name: "note".into(),
            col_type: ColumnType::Text,
            fill: ColumnValue::Null,
        },
    ];
    widen_partition(&mut schema, &mut columns, &mut dicts, 2, &added).expect("widens");

    assert_eq!(schema.columns.len(), 5);
    assert_eq!(schema.codecs.len(), 5);
    assert!(matches!(&columns[2], Some(ColumnData::Int64(v)) if v == &vec![5, 5]));
    let Some(ColumnData::Symbol(ids)) = &columns[3] else {
        panic!("zone is a symbol column");
    };
    let dict = dicts.get(&3).expect("zone has a dictionary");
    assert!(ids.iter().all(|id| dict.get(*id) == Some("north")));
    let Some(ColumnData::Symbol(nulls)) = &columns[4] else {
        panic!("note is a symbol column");
    };
    assert!(nulls.iter().all(|id| *id == NULL_SYMBOL_ID));
}

#[test]
fn a_column_the_partition_holds_is_left_as_stored() {
    let mut schema = partition_schema();
    let mut columns = vec![
        Some(ColumnData::Timestamp(vec![1000])),
        Some(ColumnData::Float64(vec![0.5])),
    ];
    let added = [AddedTsColumn {
        name: "cpu".into(),
        col_type: ColumnType::Float64,
        fill: ColumnValue::Float64(9.0),
    }];
    widen_partition(&mut schema, &mut columns, &mut HashMap::new(), 1, &added).expect("widens");
    assert_eq!(schema.columns.len(), 2);
    assert!(matches!(&columns[1], Some(ColumnData::Float64(v)) if v == &vec![0.5]));
}

#[test]
fn a_fill_of_another_type_is_refused() {
    assert!(filled_column("cpu", ColumnType::Float64, &ColumnValue::Bool(true), 3).is_err());
}
