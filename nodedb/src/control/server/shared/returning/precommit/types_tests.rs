use super::*;

#[test]
fn limits_follow_the_tuning_and_the_result_byte_cap() {
    let network = NetworkTuning {
        max_returning_rows: 7,
        max_returning_columns: 5,
        max_returning_cells: 30,
        max_query_result_bytes: 4096,
        ..NetworkTuning::default()
    };
    let limits = ReturningLimits::from_tuning(&network);
    assert_eq!(
        limits,
        ReturningLimits {
            rows: 7,
            columns: 5,
            cells: 30,
            payload_bytes: 4096,
        }
    );
    assert_eq!(
        ReturningLimits::from_contract(&limits.to_contract()),
        limits
    );
}

#[test]
fn the_default_tuning_sets_limits_below_the_result_byte_cap() {
    let network = NetworkTuning::default();
    let limits = ReturningLimits::from_tuning(&network);
    assert_eq!(limits.payload_bytes as u64, network.max_query_result_bytes);
    assert!(limits.rows > 0 && limits.columns > 0 && limits.cells > 0);
    assert!(limits.cells >= limits.rows);
}
