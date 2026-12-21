use super::*;

#[test]
fn tier_index_selection() {
    assert_eq!(tier_index(1), 0); // 1 byte → 64B tier
    assert_eq!(tier_index(64), 0); // 64 bytes → 64B tier
    assert_eq!(tier_index(65), 1); // 65 bytes → 128B tier
    assert_eq!(tier_index(128), 1);
    assert_eq!(tier_index(129), 2); // → 256B
    assert_eq!(tier_index(256), 2);
    assert_eq!(tier_index(512), 3);
    assert_eq!(tier_index(1024), 4);
    assert_eq!(tier_index(2048), 5);
    assert_eq!(tier_index(4096), 6);
}

#[test]
fn handle_encoding_roundtrip() {
    for tier in 0..7u8 {
        for slot in [0, 1, 100, SLOT_MASK] {
            let handle = encode_handle(tier, slot);
            assert!(!is_large_handle(handle));
            let (t, s) = decode_handle(handle);
            assert_eq!(t, tier);
            assert_eq!(s, slot);
        }
    }
}

#[test]
fn large_handle_encoding() {
    let handle = encode_large_handle(42);
    assert!(is_large_handle(handle));
    assert_eq!(decode_large_handle(handle), 42);
}

#[test]
fn basic_alloc_get_free() {
    let mut slab = SlabAllocator::new();

    // Small value (fits in 64B tier).
    let (h1, l1) = slab.alloc(b"hello");
    assert_eq!(slab.get(h1, l1), b"hello");

    // Medium value (fits in 256B tier).
    let data = vec![0xAB; 200];
    let (h2, l2) = slab.alloc(&data);
    assert_eq!(slab.get(h2, l2), &data);

    // Free and realloc.
    slab.free(h1, l1);
    let (h3, l3) = slab.alloc(b"world");
    assert_eq!(slab.get(h3, l3), b"world");
    // Should reuse the freed slot.
    assert_eq!(h3, h1);
}

#[test]
fn large_object_fallback() {
    let mut slab = SlabAllocator::new();

    let big = vec![0xFF; 8192]; // > 4KB → large object.
    let (h, l) = slab.alloc(&big);
    assert!(is_large_handle(h));
    assert_eq!(slab.get(h, l), &big);

    slab.free(h, l);
}

#[test]
fn tier_grows_on_demand() {
    let mut slab = SlabAllocator::new();

    // Fill the 64B tier (initial 64 slots).
    let mut handles = Vec::new();
    for i in 0..100u32 {
        let data = i.to_be_bytes();
        let (h, l) = slab.alloc(&data);
        handles.push((h, l));
    }

    // All values readable.
    for (i, &(h, l)) in handles.iter().enumerate() {
        let expected = (i as u32).to_be_bytes();
        assert_eq!(slab.get(h, l), &expected);
    }
}

#[test]
fn fragmentation_ratio_is_reasonable() {
    let mut slab = SlabAllocator::new();

    for i in 0..50u32 {
        slab.alloc(&i.to_be_bytes());
    }

    // 50 × 4 bytes stored in 64B slots → some waste expected.
    // Ratio includes all pre-allocated tiers (7 tiers × 64 slots each).
    let ratio = slab.fragmentation_ratio();
    assert!(ratio > 1.0); // Some waste expected (4B in 64B slots + pre-alloc'd empty tiers).
    // With 7 tiers × 64 slots = 28KB pre-allocated, and 50 × 64B = 3.2KB occupied,
    // the ratio can be up to ~150. This is expected for a freshly-initialized slab
    // with minimal usage — the pre-allocated tiers amortize across future allocations.
    assert!(ratio < 200.0);
}

#[test]
fn free_and_reuse_large_objects() {
    let mut slab = SlabAllocator::new();

    let big1 = vec![1u8; 5000];
    let (h1, l1) = slab.alloc(&big1);
    slab.free(h1, l1);

    let big2 = vec![2u8; 6000];
    let (h2, _l2) = slab.alloc(&big2);
    // Should reuse the freed large-object slot ID.
    assert_eq!(decode_large_handle(h2), decode_large_handle(h1));
}

#[test]
fn tier_stats_populated() {
    let mut slab = SlabAllocator::new();
    slab.alloc(b"small"); // 64B tier
    slab.alloc(&[0; 200]); // 256B tier

    let stats = slab.tier_stats();
    assert_eq!(stats.len(), TIER_SIZES.len());
    assert_eq!(stats[0].occupied_slots, 1); // 64B tier
    assert_eq!(stats[2].occupied_slots, 1); // 256B tier
    assert_eq!(stats[1].occupied_slots, 0); // 128B tier unused
}

#[test]
fn used_bytes_and_capacity() {
    let mut slab = SlabAllocator::new();
    let initial_cap = slab.capacity();
    assert!(initial_cap > 0); // Pre-allocated tiers.
    assert_eq!(slab.used_bytes(), 0);

    slab.alloc(b"test");
    assert_eq!(slab.used_bytes(), 64); // 4 bytes in a 64B slot.
}
