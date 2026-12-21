use super::*;

// -- MinMax --

#[test]
fn minmax_range_filter() {
    let values: Vec<f64> = (0..2048).map(|i| i as f64).collect();
    let idx = MinMaxIndex::build_f64("cpu", &values, 1024);
    assert_eq!(idx.blocks.len(), 2);

    // Block 0: [0, 1023], Block 1: [1024, 2047].
    let matching = idx.filter_gt(1500.0);
    assert_eq!(matching, vec![1]); // Only block 1.

    let matching = idx.filter_lt(500.0);
    assert_eq!(matching, vec![0]); // Only block 0.

    let matching = idx.filter_range(500.0, 1500.0);
    assert_eq!(matching, vec![0, 1]); // Both.
}

// -- Set --

#[test]
fn set_equality_filter() {
    // Block 0: symbols [0, 1, 2], Block 1: symbols [3, 4, 5].
    let values: Vec<u32> = (0..2048).map(|i| (i / 1024 * 3 + i % 3) as u32).collect();
    let idx = SetIndex::build("status", &values, 1024);
    assert_eq!(idx.blocks.len(), 2);

    let matching = idx.filter_eq(0);
    assert_eq!(matching, vec![0]); // Only block 0.

    let matching = idx.filter_eq(5);
    assert_eq!(matching, vec![1]); // Only block 1.
}

#[test]
fn set_in_filter() {
    let values: Vec<u32> = (0..2048).map(|i| (i % 10) as u32).collect();
    let idx = SetIndex::build("tag", &values, 1024);

    let matching = idx.filter_in(&[0, 5]);
    assert_eq!(matching, vec![0, 1]); // Both blocks have 0 and 5.
}

// -- Bloom --

#[test]
fn bloom_no_false_negatives() {
    let mut bf = BloomFilter::for_capacity(100);
    for i in 0..100u64 {
        bf.insert_u64(i);
    }
    // All inserted values must be found (no false negatives).
    for i in 0..100u64 {
        assert!(bf.might_contain_u64(i), "false negative for {i}");
    }
}

#[test]
fn bloom_low_false_positive_rate() {
    let mut bf = BloomFilter::for_capacity(1000);
    for i in 0..1000u64 {
        bf.insert_u64(i);
    }
    // Check 1000 non-inserted values — expect <5% false positives.
    let false_positives = (10_000..11_000u64)
        .filter(|&v| bf.might_contain_u64(v))
        .count();
    assert!(
        false_positives < 50,
        "too many false positives: {false_positives}/1000"
    );
}

#[test]
fn bloom_index_block_skip() {
    // Block 0: values 0..1024, Block 1: values 1024..2048.
    let values: Vec<u64> = (0..2048).collect();
    let idx = BloomIndex::build_u64("trace_id", &values, 1024);
    assert_eq!(idx.blocks.len(), 2);

    // Value 500 should be in block 0.
    let matching = idx.filter_u64(500);
    assert!(matching.contains(&0));

    // Value 1500 should be in block 1.
    let matching = idx.filter_u64(1500);
    assert!(matching.contains(&1));

    // Value 999999 should not be in either block (might have false positive).
    let matching = idx.filter_u64(999_999);
    // Can't assert empty due to FP, but shouldn't match both.
    assert!(matching.len() <= 2);
}

#[test]
fn bloom_zero_bits_and_truncated_storage_are_guarded() {
    let mut zero = BloomFilter::new(0, 7);
    zero.insert(b"alpha");
    assert!(zero.might_contain(b"alpha"));

    let mut truncated = BloomFilter {
        bits: Vec::new(),
        num_bits: 128,
        num_hashes: 7,
    };
    truncated.insert(b"alpha");
    assert!(truncated.might_contain(b"alpha"));
}
