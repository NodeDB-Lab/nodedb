use super::render_system_time;

fn row(fields: &[(&str, i64)]) -> rmpv::Value {
    rmpv::Value::Map(
        fields
            .iter()
            .map(|(k, v)| {
                (
                    rmpv::Value::String((*k).into()),
                    rmpv::Value::Integer((*v).into()),
                )
            })
            .collect(),
    )
}

/// A bitemporal row shows its system time in milliseconds. A plain row
/// hides the stored ordinal.
#[test]
fn system_time_renders_by_collection_kind() {
    let ordinal = 1_700_000_000_123 * 1_000_000 + 42;
    let mut bitemporal = row(&[("v", 1), ("_ts_system", ordinal), ("_ts_valid_from", 0)]);
    render_system_time(&mut bitemporal);
    assert_eq!(
        bitemporal,
        row(&[
            ("v", 1),
            ("_ts_system", 1_700_000_000_123),
            ("_ts_valid_from", 0)
        ])
    );
    let mut plain = row(&[("v", 1), ("_ts_system", ordinal)]);
    render_system_time(&mut plain);
    assert_eq!(plain, row(&[("v", 1)]));
}
