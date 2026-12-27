use super::*;

#[test]
fn cmp_desc_nan_last_finite_descending() {
    let mut scores = vec![0.1f64, 0.9, 0.5];
    scores.sort_by(|&a, &b| cmp_desc_nan_last(a, b));
    assert_eq!(scores, vec![0.9, 0.5, 0.1]);
}

#[test]
fn cmp_desc_nan_last_nan_sinks() {
    let mut scores = [f64::NAN, 0.9, 0.5, 0.1];
    scores.sort_by(|&a, &b| cmp_desc_nan_last(a, b));
    // Finite values first in descending order, NaN last.
    assert!(!scores[0].is_nan());
    assert!(!scores[1].is_nan());
    assert!(!scores[2].is_nan());
    assert!(scores[3].is_nan());
    assert!(scores[0] > scores[1]);
    assert!(scores[1] > scores[2]);
}

#[test]
fn cmp_desc_nan_last_both_nan_equal() {
    assert_eq!(cmp_desc_nan_last(f64::NAN, f64::NAN), Ordering::Equal);
}

#[test]
fn cmp_desc_nan_last_nan_vs_finite() {
    // NaN after any finite value.
    assert_eq!(cmp_desc_nan_last(f64::NAN, 0.0), Ordering::Greater);
    assert_eq!(cmp_desc_nan_last(0.0, f64::NAN), Ordering::Less);
    assert_eq!(
        cmp_desc_nan_last(f64::NAN, f64::NEG_INFINITY),
        Ordering::Greater
    );
}

#[test]
fn sample_nodes_handles_exact_and_sampled_bounds() {
    assert_eq!(sample_nodes(10, None), None);
    assert_eq!(sample_nodes(10, Some(0)), None);
    assert_eq!(sample_nodes(10, Some(10)), None);
    assert_eq!(sample_nodes(10, Some(25)), None);
    assert_eq!(sample_nodes(0, Some(1)), None);

    let first = sample_nodes(20, Some(5)).expect("sampled pivots");
    let second = sample_nodes(20, Some(5)).expect("deterministic repeat");
    assert_eq!(first, second);
    assert_eq!(first.len(), 5);
    let unique: std::collections::HashSet<usize> = first.iter().copied().collect();
    assert_eq!(unique.len(), 5);
    assert!(first.iter().all(|&i| i < 20));
}
