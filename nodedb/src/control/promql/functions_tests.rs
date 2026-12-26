use super::*;

fn samples(pairs: &[(i64, f64)]) -> Vec<Sample> {
    pairs
        .iter()
        .map(|&(t, v)| Sample {
            timestamp_ms: t,
            value: v,
        })
        .collect()
}

#[test]
fn test_rate_monotonic() {
    // 0→10→20→30 over 3 seconds = 10/s
    let s = samples(&[(0, 0.0), (1000, 10.0), (2000, 20.0), (3000, 30.0)]);
    assert!((rate(&s).unwrap() - 10.0).abs() < 1e-9);
}

#[test]
fn test_rate_counter_reset() {
    // 100 → 5 (reset) → 15: increase = 5 + 10 = 15 over 2s = 7.5/s
    let s = samples(&[(0, 100.0), (1000, 5.0), (2000, 15.0)]);
    assert!((rate(&s).unwrap() - 7.5).abs() < 1e-9);
}

#[test]
fn test_irate() {
    let s = samples(&[(0, 0.0), (1000, 10.0), (2000, 50.0)]);
    // Only uses last two: (50-10)/1s = 40
    assert!((irate(&s).unwrap() - 40.0).abs() < 1e-9);
}

#[test]
fn test_increase() {
    let s = samples(&[(0, 0.0), (1000, 10.0), (2000, 20.0)]);
    // rate=10/s, dt=2s, increase=20
    assert!((increase(&s).unwrap() - 20.0).abs() < 1e-9);
}

#[test]
fn test_delta() {
    let s = samples(&[(0, 10.0), (1000, 7.0), (2000, 15.0)]);
    assert!((delta(&s).unwrap() - 5.0).abs() < 1e-9);
}

#[test]
fn test_idelta() {
    let s = samples(&[(0, 10.0), (1000, 7.0), (2000, 15.0)]);
    assert!((idelta(&s).unwrap() - 8.0).abs() < 1e-9);
}

#[test]
fn test_deriv_linear() {
    // Perfect linear: y = 2x (x in seconds)
    let s = samples(&[(0, 0.0), (1000, 2.0), (2000, 4.0), (3000, 6.0)]);
    assert!((deriv(&s).unwrap() - 2.0).abs() < 1e-9);
}

#[test]
fn test_predict_linear() {
    let s = samples(&[(0, 0.0), (1000, 2.0), (2000, 4.0)]);
    // slope=2/s, last=4, predict at +5s: 4+2*5=14
    assert!((predict_linear(&s, 5.0).unwrap() - 14.0).abs() < 1e-9);
}

#[test]
fn test_avg_over_time() {
    let s = samples(&[(0, 2.0), (1000, 4.0), (2000, 6.0)]);
    assert!((avg_over_time(&s).unwrap() - 4.0).abs() < 1e-9);
}

#[test]
fn test_sum_over_time() {
    let s = samples(&[(0, 1.0), (1000, 2.0), (2000, 3.0)]);
    assert!((sum_over_time(&s).unwrap() - 6.0).abs() < 1e-9);
}

#[test]
fn test_min_max_over_time() {
    let s = samples(&[(0, 5.0), (1000, 2.0), (2000, 8.0)]);
    assert!((min_over_time(&s).unwrap() - 2.0).abs() < 1e-9);
    assert!((max_over_time(&s).unwrap() - 8.0).abs() < 1e-9);
}

#[test]
fn test_count_over_time() {
    let s = samples(&[(0, 1.0), (1000, 2.0), (2000, 3.0)]);
    assert!((count_over_time(&s).unwrap() - 3.0).abs() < 1e-9);
}

#[test]
fn test_quantile_over_time() {
    let s = samples(&[(0, 1.0), (1000, 2.0), (2000, 3.0), (3000, 4.0), (4000, 5.0)]);
    assert!((quantile_over_time(0.5, &s).unwrap() - 3.0).abs() < 1e-9);
    assert!(quantile_over_time(f64::NAN, &s).unwrap().is_nan());
    assert_eq!(quantile_over_time(-0.5, &s), Some(f64::NEG_INFINITY));
    assert_eq!(quantile_over_time(1.5, &s), Some(f64::INFINITY));

    let with_nan = samples(&[
        (0, 1.0),
        (1000, f64::NAN),
        (2000, 3.0),
        (3000, -f64::NAN),
        (4000, 2.0),
    ]);
    let q0 = quantile_over_time(0.0, &with_nan).unwrap();
    assert!((q0 - 1.0).abs() < 1e-9);
    let q50 = quantile_over_time(0.5, &with_nan).unwrap();
    assert!((q50 - 2.0).abs() < 1e-9);

    let all_nan = samples(&[(0, f64::NAN), (1000, -f64::NAN)]);
    assert!(quantile_over_time(0.5, &all_nan).unwrap().is_nan());
}

#[test]
fn test_insufficient_samples() {
    let one = samples(&[(0, 1.0)]);
    assert!(rate(&one).is_none());
    assert!(irate(&one).is_none());
    assert!(delta(&one).is_none());
    assert!(deriv(&one).is_none());
}
