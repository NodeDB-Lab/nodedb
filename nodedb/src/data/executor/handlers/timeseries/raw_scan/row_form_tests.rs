use super::*;

fn row(cells: &[(&str, Value)]) -> TypedTsRow {
    TypedTsRow(
        cells
            .iter()
            .map(|(name, value)| ((*name).to_string(), value.clone()))
            .collect(),
    )
}

/// A typed row renders its system time as the rmpv form does: a plain
/// row hides the stored ordinal, a bitemporal row shows its millisecond.
#[test]
fn system_time_renders_as_the_rmpv_form_renders_it() {
    let ordinal = 1_700_000_000_123 * 1_000_000 + 42;
    let mut plain = row(&[
        ("v", Value::Integer(1)),
        (TS_SYSTEM, Value::Integer(ordinal)),
        (TS_SERIES, Value::Integer(9)),
    ]);
    plain.render_system_time();
    assert_eq!(plain, row(&[("v", Value::Integer(1))]));
    let mut bitemporal = row(&[
        (TS_SYSTEM, Value::Integer(ordinal)),
        (TS_VALID_FROM, Value::Integer(0)),
    ]);
    bitemporal.render_system_time();
    assert_eq!(
        bitemporal
            .0
            .iter()
            .find(|(name, _)| name == TS_SYSTEM)
            .map(|(_, value)| value),
        Some(&Value::Integer(1_700_000_000_123))
    );
}
