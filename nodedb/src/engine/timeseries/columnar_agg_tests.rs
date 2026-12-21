use super::*;

#[test]
fn empty_aggregate() {
    let result = aggregate_f64(&[]);
    assert_eq!(result.count, 0);
    assert!(result.min.is_nan());
}

#[test]
fn simple_aggregate() {
    let values = [1.0, 2.0, 3.0, 4.0, 5.0];
    let result = aggregate_f64(&values);
    assert_eq!(result.count, 5);
    assert!((result.sum - 15.0).abs() < f64::EPSILON);
    assert!((result.min - 1.0).abs() < f64::EPSILON);
    assert!((result.max - 5.0).abs() < f64::EPSILON);
    assert!((result.avg() - 3.0).abs() < f64::EPSILON);
    assert!((result.first - 1.0).abs() < f64::EPSILON);
    assert!((result.last - 5.0).abs() < f64::EPSILON);
}

#[test]
fn kahan_accuracy() {
    // Kahan compensated summation should handle this better than naive sum.
    let mut values = vec![1e-10; 1_000_000];
    values.insert(0, 1.0);
    let result = aggregate_f64(&values);
    let expected = 1.0 + 1_000_000.0 * 1e-10;
    let error = (result.sum - expected).abs();
    assert!(
        error < 1e-6,
        "Kahan sum error too large: {error} (sum={}, expected={expected})",
        result.sum
    );
}

#[test]
fn i64_aggregate() {
    let values = [10, 20, 30, 40, 50];
    let result = aggregate_i64(&values);
    assert_eq!(result.count, 5);
    assert_eq!(result.sum, 150);
    assert_eq!(result.min, 10);
    assert_eq!(result.max, 50);
    assert!((result.avg() - 30.0).abs() < f64::EPSILON);
}

#[test]
fn timestamp_filter() {
    let timestamps = [100, 200, 300, 400, 500];
    let indices = timestamp_range_filter(&timestamps, 200, 400);
    assert_eq!(indices, vec![1, 2, 3]);
}

#[test]
fn filtered_aggregate() {
    let values = [1.0, 2.0, 3.0, 4.0, 5.0];
    let indices = vec![1, 2, 3]; // select values[1..3]
    let result = aggregate_f64_filtered(&values, &indices);
    assert_eq!(result.count, 3);
    assert!((result.sum - 9.0).abs() < f64::EPSILON);
    assert!((result.first - 2.0).abs() < f64::EPSILON);
    assert!((result.last - 4.0).abs() < f64::EPSILON);
}

#[test]
fn time_bucket_aggregate() {
    let timestamps = [0, 100, 200, 300, 400, 500, 600, 700, 800, 900];
    let values = [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0];
    let buckets = aggregate_by_time_bucket(&timestamps, &values, 500);
    assert_eq!(buckets.len(), 2);
    assert_eq!(buckets[0].0, 0);
    assert_eq!(buckets[0].1.count, 5);
    assert!((buckets[0].1.sum - 15.0).abs() < f64::EPSILON);
    assert_eq!(buckets[1].0, 500);
    assert_eq!(buckets[1].1.count, 5);
    assert!((buckets[1].1.sum - 40.0).abs() < f64::EPSILON);
}

#[test]
fn nan_values_skipped() {
    let values = [1.0, f64::NAN, 3.0, f64::NAN, 5.0];
    let result = aggregate_f64(&values);
    assert_eq!(result.count, 3);
    assert!((result.sum - 9.0).abs() < f64::EPSILON);
}

#[test]
fn i64_overflow_safe() {
    let values = [i64::MAX, i64::MAX];
    let result = aggregate_i64(&values);
    assert_eq!(result.sum, 2 * i64::MAX as i128);
}
