use super::*;
use crate::engine::timeseries::columnar_memtable::{
    ColumnData, ColumnType, ColumnarMemtable, ColumnarMemtableConfig, ColumnarSchema, TimeKind,
};
use nodedb_types::InstantKind;

const MS: i64 = 1_583_402_400_000;

fn memtable(kind: TimeKind) -> ColumnarMemtable {
    let schema = ColumnarSchema {
        columns: vec![
            ("ts".into(), ColumnType::Timestamp(kind)),
            ("v".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 2],
    };
    ColumnarMemtable::new(schema, ColumnarMemtableConfig::default())
}

fn emit(kind: TimeKind, millis: i64) -> crate::Result<Vec<u8>> {
    let mt = memtable(kind);
    let data = ColumnData::Timestamp(vec![millis].into());
    let mut buf = Vec::new();
    emit_column_value(&mut buf, &mt, 0, &ColumnType::Timestamp(kind), &data, 0)?;
    Ok(buf)
}

#[test]
fn an_instant_column_emits_a_typed_instant_ext() {
    let buf = emit(TimeKind::Instant(InstantKind::Naive), MS).expect("emit");
    assert_eq!(
        nodedb_types::read_instant(&buf, 0),
        Some((InstantKind::Naive, MS * 1000))
    );
    let buf = emit(TimeKind::Instant(InstantKind::Utc), MS).expect("emit");
    assert_eq!(
        nodedb_types::read_instant(&buf, 0),
        Some((InstantKind::Utc, MS * 1000))
    );
}

#[test]
fn a_millis_column_emits_the_integer_stored() {
    let buf = emit(TimeKind::Millis, MS).expect("emit");
    let mut expected = Vec::new();
    nodedb_query::msgpack_scan::write_i64(&mut expected, MS);
    assert_eq!(buf, expected);
}

/// A projected row carries a declared `TIMESTAMP` cell as the instant the
/// row reader typed it, and the `_ts_system` audit column as the integer
/// millisecond of the ordinal it stores.
#[test]
fn a_projected_row_keeps_instant_cells_and_integer_system_time() {
    use nodedb_types::NdbDateTime;
    use nodedb_types::columnar::schema::TS_SYSTEM;
    use nodedb_types::columnar::{ColumnDef, ColumnType};

    let schema = nodedb_types::columnar::ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("at", ColumnType::Timestamp),
        ColumnDef::required(TS_SYSTEM, ColumnType::Int64),
    ])
    .expect("valid schema");
    let at = Value::NaiveDateTime(NdbDateTime::from_micros(MS * 1000));
    // An ordinal inside millisecond `MS`.
    let ordinal = MS * nodedb_types::NANOS_PER_MS + 7;
    let row = [Value::Integer(1), at.clone(), Value::Integer(ordinal)];

    let Value::Object(all) = row_to_projected_value(
        &row,
        &schema,
        &[],
        &[],
        false,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("project") else {
        panic!("a projected row is an object");
    };
    assert_eq!(all.get("at"), Some(&at));
    assert_eq!(all.get(TS_SYSTEM), Some(&Value::Integer(MS)));

    let projection = ["at".to_string()];
    let Value::Object(audit) = row_to_projected_value(
        &row,
        &schema,
        &projection,
        &[],
        true,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("project") else {
        panic!("a projected row is an object");
    };
    assert_eq!(audit.get("at"), Some(&at));
    assert_eq!(
        audit.get(TS_SYSTEM),
        Some(&Value::Integer(MS)),
        "an all-versions read forces the system-time column into the projection"
    );
    assert!(!audit.contains_key("id"));
}

/// An `(id, name, city)` schema and one row, for the computed-column
/// projection tests.
fn name_city_row() -> (nodedb_types::columnar::ColumnarSchema, [Value; 3]) {
    use nodedb_types::columnar::{ColumnDef, ColumnType};
    let schema = nodedb_types::columnar::ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("name", ColumnType::String),
        ColumnDef::required("city", ColumnType::String),
    ])
    .expect("valid schema");
    let row = [
        Value::Integer(1),
        Value::String("ali".into()),
        Value::String("temerloh".into()),
    ];
    (schema, row)
}

fn upper(alias: &str, column: &str) -> crate::bridge::expr_eval::ComputedColumn {
    use crate::bridge::expr_eval::{ComputedColumn, SqlExpr};
    ComputedColumn {
        alias: alias.into(),
        expr: SqlExpr::Function {
            name: "upper".into(),
            args: vec![SqlExpr::Column(column.into())],
        },
    }
}

/// A computed column reads a stored column the projection leaves out.
/// The output carries the projected column and the computed alias only.
#[test]
fn a_computed_column_reads_a_column_outside_the_projection() {
    let (schema, row) = name_city_row();
    let projection = ["name".to_string()];
    let computed = [upper("upper(city)", "city")];
    let Value::Object(obj) = row_to_projected_value(
        &row,
        &schema,
        &projection,
        &computed,
        false,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("project") else {
        panic!("a projected row is an object");
    };
    assert_eq!(obj.get("name"), Some(&Value::String("ali".into())));
    assert_eq!(
        obj.get("upper(city)"),
        Some(&Value::String("TEMERLOH".into())),
        "the computed column must see `city` although only `name` is projected"
    );
    assert!(!obj.contains_key("city"), "an unprojected column stays out");
    assert!(!obj.contains_key("id"), "an unprojected column stays out");
}

/// A computed alias that names a stored column carries the evaluated
/// value, never the stored one.
#[test]
fn a_computed_alias_shadowing_a_stored_column_carries_the_computed_value() {
    let (schema, row) = name_city_row();
    let computed = [upper("name", "name")];
    let Value::Object(obj) = row_to_projected_value(
        &row,
        &schema,
        &[],
        &computed,
        false,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("project") else {
        panic!("a projected row is an object");
    };
    assert_eq!(obj.get("name"), Some(&Value::String("ALI".into())));
}

#[test]
fn a_millisecond_count_past_the_microsecond_range_is_an_error() {
    let err = emit(TimeKind::Instant(InstantKind::Naive), i64::MAX)
        .expect_err("i64::MAX ms cannot be expressed in microseconds");
    assert!(err.to_string().contains("time cell"), "{err}");
    assert!(emit(TimeKind::Millis, i64::MAX).is_ok());
}
