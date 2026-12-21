use super::*;
use crate::engine::timeseries::ilp::parse_batch;

/// A clone copy's `_ts_system` reads only as an integer. A float, a
/// string or a boolean is never coerced to an ordinal.
#[test]
fn the_system_ordinal_reads_only_an_integer() {
    let parsed = parse_batch(
        "m _ts_system=7i 1\n\
         m _ts_system=8u 1\n\
         m _ts_system=7.9 1\n\
         m _ts_system=\"7\" 1\n\
         m _ts_system=t 1\n\
         m _ts_system=18446744073709551615u 1\n\
         m v=1i 1",
    )
    .expect("valid ILP");
    let ordinals: Vec<Option<i64>> = parsed.lines().iter().map(line_system_ordinal).collect();
    assert_eq!(
        ordinals,
        vec![Some(7), Some(8), None, None, None, None, None]
    );
}
