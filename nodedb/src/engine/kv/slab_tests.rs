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

    // The 64B tier takes 64 slots, so 100 values double it once.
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

    // 50 values of 4 bytes take 50 of the 64 slots of one tier.
    assert_eq!(slab.fragmentation_ratio(), 64.0 / 50.0);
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
    assert_eq!(slab.capacity(), 0, "a new allocator holds no memory");
    assert_eq!(slab.used_bytes(), 0);

    slab.alloc(b"test");
    assert_eq!(slab.used_bytes(), 64); // 4 bytes in a 64B slot.
    assert_eq!(slab.capacity(), 64 * FIRST_SLOTS_PER_TIER);
}

/// Each size class takes memory on its own first value, and a freed slot of a
/// grown tier serves the next value. Mutation: build each tier with its first
/// slots, and the capacity starts at every tier's memory.
#[test]
fn a_tier_takes_memory_on_its_first_value() {
    let mut slab = SlabAllocator::new();
    let mut expected = 0;
    for &size in TIER_SIZES {
        let data = vec![7u8; size];
        let (handle, len) = slab.alloc(&data);
        expected += size * FIRST_SLOTS_PER_TIER;
        assert_eq!(slab.capacity(), expected, "tier {size}");
        assert_eq!(slab.get(handle, len), &data);
        slab.free(handle, len);
        assert_eq!(slab.alloc(&data).0, handle, "tier {size} reuses the slot");
        assert_eq!(slab.capacity(), expected, "tier {size} does not grow");
    }
}
