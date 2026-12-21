use super::*;

#[test]
fn unwindowed_always_visible() {
    let config = WindowConfig::none();
    assert!(config.is_unwindowed());
    assert!(config.bounds(1000).is_none());
}

fn start_of(config: &WindowConfig, now_ms: u64) -> u64 {
    let bounds = config.bounds(now_ms).expect("windowed config has bounds");
    assert_eq!(bounds.end_ms, None, "calendar windows have no upper bound");
    bounds.start_ms
}

#[test]
fn daily_window_start() {
    // 2024-05-02 15:36:40 UTC = 1714664200000 ms
    let now_ms = 1714664200000u64;
    let config = WindowConfig::daily("updated_at");
    let start = start_of(&config, now_ms);
    // 2024-05-02 00:00:00 UTC = 1714608000000 ms
    assert_eq!(start, 1_714_608_000_000);
    assert!(now_ms - start < MS_PER_DAY);
}

#[test]
fn weekly_window_start() {
    // 2024-05-02 (Thursday) 15:36:40 UTC
    let now_ms = 1714664200000u64;
    let config = WindowConfig::weekly("updated_at");
    let start = start_of(&config, now_ms);
    // Monday 2024-04-29 00:00:00 UTC.
    assert_eq!(start, 1_714_348_800_000);
    assert!(start <= now_ms);
    assert!(now_ms - start < 7 * MS_PER_DAY);
    // Verify it's a Monday.
    let start_days = start / MS_PER_DAY;
    let dow = (start_days + 3) % 7; // 0=Monday
    assert_eq!(dow, 0, "window start should be Monday");
}

#[test]
fn monthly_window_start() {
    // 2024-05-15 12:00:00 UTC
    let now_ms = 1715774400000u64;
    let config = WindowConfig::monthly("updated_at");
    let start = start_of(&config, now_ms);
    // 2024-05-01 00:00:00 UTC
    let (y, m, d) = seconds_to_ymd(start / MS_PER_SECOND);
    assert_eq!(y, 2024);
    assert_eq!(m, 5);
    assert_eq!(d, 1);
}

#[test]
fn custom_window() {
    let start = 1000u64;
    let end = 2000u64;
    let config = WindowConfig::custom("ts", start, end);

    // Inside the window: the configured range.
    let inside = config.bounds(1500).expect("custom window has bounds");
    assert_eq!(
        inside,
        WindowBounds {
            start_ms: 1000,
            end_ms: Some(2000)
        }
    );

    // Before or after the window: a range that admits nothing.
    for now_ms in [500, 2000, 2500] {
        let outside = config.bounds(now_ms).expect("custom window has bounds");
        for ts in [0, 999, 1000, 1999, 2000, i128::from(u64::MAX)] {
            assert!(!outside.contains(ColumnTimestamp::Millis(ts)));
        }
        assert!(!outside.contains(ColumnTimestamp::FractionalMillis(f64::INFINITY)));
    }
}

#[test]
fn bounds_contain_only_the_half_open_range() {
    let bounds = WindowBounds {
        start_ms: 1000,
        end_ms: Some(2000),
    };
    assert!(!bounds.contains(ColumnTimestamp::Millis(999)));
    assert!(bounds.contains(ColumnTimestamp::Millis(1000)));
    assert!(bounds.contains(ColumnTimestamp::Millis(1999)));
    assert!(!bounds.contains(ColumnTimestamp::Millis(2000)));
    assert!(!bounds.contains(ColumnTimestamp::Millis(-1)));
    assert!(!bounds.contains(ColumnTimestamp::FractionalMillis(999.5)));
    assert!(bounds.contains(ColumnTimestamp::FractionalMillis(1000.5)));
    assert!(!bounds.contains(ColumnTimestamp::FractionalMillis(2000.0)));
    assert!(!bounds.contains(ColumnTimestamp::FractionalMillis(f64::NAN)));
}

#[test]
fn open_bounds_have_no_upper_limit() {
    let bounds = WindowBounds {
        start_ms: 1000,
        end_ms: None,
    };
    assert!(bounds.contains(ColumnTimestamp::Millis(i128::from(u64::MAX))));
    assert!(bounds.contains(ColumnTimestamp::FractionalMillis(1e300)));
    assert!(!bounds.contains(ColumnTimestamp::Millis(999)));
}

#[test]
fn ymd_roundtrip() {
    // 2024-01-01 00:00:00 UTC
    let ms = ymd_to_ms(2024, 1, 1);
    let (y, m, d) = seconds_to_ymd(ms / MS_PER_SECOND);
    assert_eq!((y, m, d), (2024, 1, 1));

    // 1970-01-01 (epoch)
    let ms = ymd_to_ms(1970, 1, 1);
    assert_eq!(ms, 0);

    // 2000-02-29 (leap year)
    let ms = ymd_to_ms(2000, 2, 29);
    let (y, m, d) = seconds_to_ymd(ms / MS_PER_SECOND);
    assert_eq!((y, m, d), (2000, 2, 29));
}

#[test]
fn start_of_day_boundary() {
    // Exactly midnight.
    let midnight = 1714608000000u64; // Some midnight
    assert_eq!(start_of_day_utc(midnight), midnight);
    // One ms before midnight.
    assert_eq!(start_of_day_utc(midnight - 1), midnight - MS_PER_DAY);
}
