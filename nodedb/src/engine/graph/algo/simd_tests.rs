use super::*;

#[test]
fn fill_f64_works() {
    const TEST_VAL: f64 = 0.75;
    let mut buf = vec![0.0f64; 17]; // Non-aligned size to test tail.
    simd_fill_f64(&mut buf, TEST_VAL);
    for &v in &buf {
        assert_eq!(v, TEST_VAL);
    }
}

#[test]
fn l1_norm_delta_basic() {
    let a = vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0];
    let b = vec![1.5, 2.5, 3.5, 4.5, 5.5, 6.5, 7.5, 8.5, 9.5];
    let result = simd_l1_norm_delta(&a, &b);
    assert!(
        (result - 4.5).abs() < 1e-10,
        "L1 delta = {result}, expected 4.5"
    );
}

#[test]
fn l1_norm_delta_identical() {
    let a = vec![1.0; 100];
    let b = vec![1.0; 100];
    assert!(simd_l1_norm_delta(&a, &b).abs() < 1e-15);
}

#[test]
fn l1_norm_delta_empty() {
    assert_eq!(simd_l1_norm_delta(&[], &[]), 0.0);
}

#[test]
fn dangling_sum_works() {
    let ranks = vec![0.1, 0.2, 0.3, 0.4, 0.5];
    let mask = vec![true, false, true, false, true]; // 0.1 + 0.3 + 0.5 = 0.9
    let result = simd_dangling_sum(&ranks, &mask);
    assert!((result - 0.9).abs() < 1e-10, "dangling sum = {result}");
}

#[test]
fn dangling_sum_all_dangling() {
    let ranks = vec![0.25; 4];
    let mask = vec![true; 4];
    let result = simd_dangling_sum(&ranks, &mask);
    assert!((result - 1.0).abs() < 1e-10);
}

#[test]
fn dangling_sum_none_dangling() {
    let ranks = vec![0.25; 4];
    let mask = vec![false; 4];
    assert!(simd_dangling_sum(&ranks, &mask).abs() < 1e-15);
}

#[test]
fn sorted_intersection_count_basic() {
    let a = vec![1, 3, 5, 7, 9];
    let b = vec![2, 3, 5, 8, 9, 11];
    assert_eq!(simd_sorted_intersection_count(&a, &b), 3); // {3, 5, 9}
}

#[test]
fn sorted_intersection_count_disjoint() {
    let a = vec![1, 3, 5];
    let b = vec![2, 4, 6];
    assert_eq!(simd_sorted_intersection_count(&a, &b), 0);
}

#[test]
fn sorted_intersection_count_identical() {
    let a = vec![1, 2, 3, 4, 5];
    assert_eq!(simd_sorted_intersection_count(&a, &a), 5);
}

#[test]
fn sorted_intersection_count_empty() {
    assert_eq!(simd_sorted_intersection_count(&[], &[1, 2, 3]), 0);
}

#[test]
fn runtime_detection() {
    let rt = runtime();
    // Should detect something — at minimum "scalar".
    assert!(!rt.name.is_empty());
}

#[test]
fn large_l1_norm() {
    // Test with sizes that exercise SIMD lanes + scalar tail.
    for size in [7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 1000] {
        let a: Vec<f64> = (0..size).map(|i| i as f64 * 0.1).collect();
        let b: Vec<f64> = (0..size).map(|i| i as f64 * 0.1 + 0.01).collect();
        let result = simd_l1_norm_delta(&a, &b);
        let expected = size as f64 * 0.01;
        assert!(
            (result - expected).abs() < 1e-6,
            "size={size}: got {result}, expected {expected}"
        );
    }
}
