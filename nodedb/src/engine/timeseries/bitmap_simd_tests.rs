use super::*;

#[test]
fn runtime_detects() {
    let o = ops();
    assert!(!o.name.is_empty());
}

#[test]
fn and_correctness() {
    let o = ops();
    let a: Vec<u64> = (0..100)
        .map(|i| 0xFFFF_FFFF_0000_0000u64.wrapping_add(i))
        .collect();
    let b: Vec<u64> = (0..100)
        .map(|i| 0x0000_FFFF_FFFF_0000u64.wrapping_add(i * 2))
        .collect();
    let mut out = vec![0u64; 100];
    (o.and_slices)(&a, &b, &mut out);
    for i in 0..100 {
        assert_eq!(out[i], a[i] & b[i], "mismatch at {i}");
    }
}

#[test]
fn or_correctness() {
    let o = ops();
    let a: Vec<u64> = (0..100).map(|i| i * 3).collect();
    let b: Vec<u64> = (0..100).map(|i| i * 7).collect();
    let mut out = vec![0u64; 100];
    (o.or_slices)(&a, &b, &mut out);
    for i in 0..100 {
        assert_eq!(out[i], a[i] | b[i], "mismatch at {i}");
    }
}

#[test]
fn small_input() {
    let o = ops();
    let a = [0xFF_u64, 0x00];
    let b = [0x0F_u64, 0xF0];
    let mut out = [0u64; 2];
    (o.and_slices)(&a, &b, &mut out);
    assert_eq!(out, [0x0F, 0x00]);
    (o.or_slices)(&a, &b, &mut out);
    assert_eq!(out, [0xFF, 0xF0]);
}
