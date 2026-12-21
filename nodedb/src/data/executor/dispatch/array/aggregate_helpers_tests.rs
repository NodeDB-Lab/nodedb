use super::*;

/// The `group` cell of each dim type decodes as the value a slice row
/// holds for that dim. A timestamp dim reads as a naive instant.
#[test]
fn a_group_cell_takes_its_dim_type() {
    let decode = |c: &CoordValue| {
        let cell = coord_to_agg_cell(c).expect("cell");
        let bytes = zerompk::to_msgpack_vec(&cell).expect("encode");
        nodedb_types::value_from_msgpack(&bytes).expect("decode")
    };
    let ms = 1_768_435_200_000;
    let instant = NdbDateTime::from_millis(ms).expect("in range");
    assert_eq!(
        decode(&CoordValue::TimestampMs(ms)),
        nodedb_types::Value::NaiveDateTime(instant)
    );
    assert_eq!(
        decode(&CoordValue::Int64(7)),
        nodedb_types::Value::Integer(7)
    );
    assert_eq!(
        decode(&CoordValue::Float64(102.5)),
        nodedb_types::Value::Float(102.5)
    );
    assert_eq!(
        decode(&CoordValue::String("chrX".into())),
        nodedb_types::Value::String("chrX".into())
    );
}
