use super::*;

#[test]
fn zero_intervals_are_config_errors_not_panics() {
    let s = Duration::from_secs(1);
    let zero = Duration::ZERO;
    let max_wal = DEFAULT_MAX_WAL_BYTES;
    for (interval, archive, field) in [
        (zero, s, "checkpoint.interval_secs"),
        (s, zero, "checkpoint.wal_archive_interval_secs"),
    ] {
        let err = CheckpointManagerConfig::new(interval, s, archive, max_wal).unwrap_err();
        assert!(matches!(err, crate::Error::Config { .. }), "{err}");
        assert!(err.to_string().contains(field), "{err}");
    }
    assert!(CheckpointManagerConfig::new(s, s, s, max_wal).is_ok());
}

#[test]
fn zero_max_wal_bytes_is_config_error() {
    let s = Duration::from_secs(1);
    let err = CheckpointManagerConfig::new(s, s, s, 0).unwrap_err();
    assert!(matches!(err, crate::Error::Config { .. }), "{err}");
    assert!(
        err.to_string().contains("checkpoint.max_wal_size_mb"),
        "{err}"
    );
}
