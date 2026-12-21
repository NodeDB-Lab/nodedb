use super::*;

fn row(ts: i64, data: &str) -> TimestampedRow<String> {
    TimestampedRow {
        timestamp_ms: ts,
        data: data.to_string(),
    }
}

#[test]
fn basic_asof_join() {
    let left = vec![row(100, "a"), row(200, "b"), row(300, "c")];
    let right = vec![row(90, "x"), row(150, "y"), row(250, "z")];

    let results = asof_join(&left, &right, i64::MAX);
    assert_eq!(results.len(), 3);

    // left 100 → right 90 (closest preceding)
    assert_eq!(results[0].right.as_ref().unwrap().data, "x");
    // left 200 → right 150
    assert_eq!(results[1].right.as_ref().unwrap().data, "y");
    // left 300 → right 250
    assert_eq!(results[2].right.as_ref().unwrap().data, "z");
}

#[test]
fn exact_match() {
    let left = vec![row(100, "a"), row(200, "b")];
    let right = vec![row(100, "x"), row(200, "y")];

    let results = asof_join(&left, &right, 0);
    assert_eq!(results[0].right.as_ref().unwrap().data, "x");
    assert_eq!(results[1].right.as_ref().unwrap().data, "y");
}

#[test]
fn tolerance_window() {
    let left = vec![row(100, "a"), row(200, "b")];
    let right = vec![row(50, "x"), row(180, "y")];

    // Tolerance = 10ms.
    let results = asof_join(&left, &right, 10);
    // left 100 - right 50 = gap 50 > 10 → no match
    assert!(results[0].right.is_none());
    // left 200 - right 180 = gap 20 > 10 → no match
    assert!(results[1].right.is_none());

    // Tolerance = 50ms.
    let results = asof_join(&left, &right, 50);
    assert_eq!(results[0].right.as_ref().unwrap().data, "x"); // gap 50 == 50
    assert_eq!(results[1].right.as_ref().unwrap().data, "y"); // gap 20 <= 50
}

#[test]
fn no_right_rows() {
    let left = vec![row(100, "a")];
    let right: Vec<TimestampedRow<String>> = vec![];
    let results = asof_join(&left, &right, i64::MAX);
    assert!(results[0].right.is_none());
}

#[test]
fn right_all_after_left() {
    let left = vec![row(100, "a")];
    let right = vec![row(200, "x"), row(300, "y")];
    let results = asof_join(&left, &right, i64::MAX);
    // No right row at or before 100.
    assert!(results[0].right.is_none());
}

#[test]
fn keyed_asof_join() {
    let left = vec![
        TimestampedRow {
            timestamp_ms: 100,
            data: ("host-a", 1.0),
        },
        TimestampedRow {
            timestamp_ms: 200,
            data: ("host-b", 2.0),
        },
        TimestampedRow {
            timestamp_ms: 300,
            data: ("host-a", 3.0),
        },
    ];
    let right = vec![
        TimestampedRow {
            timestamp_ms: 90,
            data: ("host-a", 10.0),
        },
        TimestampedRow {
            timestamp_ms: 150,
            data: ("host-b", 20.0),
        },
        TimestampedRow {
            timestamp_ms: 250,
            data: ("host-a", 30.0),
        },
    ];

    let results = asof_join_keyed(&left, &right, i64::MAX, |d| d.0, |d| d.0);
    assert_eq!(results.len(), 3);

    // host-a at 100 → right host-a at 90
    assert_eq!(results[0].right.as_ref().unwrap().data.1, 10.0);
    // host-b at 200 → right host-b at 150
    assert_eq!(results[1].right.as_ref().unwrap().data.1, 20.0);
    // host-a at 300 → right host-a at 250
    assert_eq!(results[2].right.as_ref().unwrap().data.1, 30.0);
}

#[test]
fn wide_timestamp_range_does_not_overflow() {
    let left = vec![row(i64::MAX, "a")];
    let right = vec![row(i64::MIN, "x")];

    let unlimited = asof_join(&left, &right, i64::MAX);
    assert_eq!(unlimited[0].right.as_ref().unwrap().data, "x");

    let limited = asof_join(&left, &right, 1000);
    assert!(limited[0].right.is_none());

    let keyed_unlimited = asof_join_keyed(&left, &right, i64::MAX, |_| "k", |_| "k");
    assert_eq!(keyed_unlimited[0].right.as_ref().unwrap().data, "x");

    let keyed_limited = asof_join_keyed(&left, &right, i64::MAX - 1, |_| "k", |_| "k");
    assert!(keyed_limited[0].right.is_none());
}

#[test]
fn keyed_asof_join_rejects_negative_gap() {
    assert!(!within_tolerance(100, 200, 0));
    assert!(!within_tolerance(100, 200, i64::MAX));
    assert!(!within_tolerance(100, 100, -1));

    let left = vec![row(100, "a")];
    let right = vec![row(100, "exact")];
    let results = asof_join_keyed(&left, &right, -1, |_| "k", |_| "k");
    assert!(results[0].right.is_none());
}
