use super::*;

#[test]
fn reserve_from_global_carves_disjoint_advancing_ranges() {
    let c = ClusterCounter::new(0, 0);
    let (s0, e0) = c.reserve_from_global(10).unwrap();
    assert_eq!((s0, e0), (1, 11));
    let (s1, e1) = c.reserve_from_global(5).unwrap();
    assert_eq!((s1, e1), (11, 16));
    assert!(e0 <= s1, "ranges must not overlap");
    assert_eq!(c.current_hwm(), 15);
    assert!(matches!(
        c.reserve_from_global(0),
        Err(SurrogateAllocError::EmptyBatch)
    ));
}

#[test]
fn reserve_at_index_advances_once_then_skips_replay() {
    let c = ClusterCounter::new(0, 0);
    let first = c.reserve_at_index(10, 4).unwrap();
    assert_eq!(first, Some((1, 5)));
    assert_eq!(c.current_hwm(), 4);
    assert_eq!(c.last_reserve_index(), 10);

    let replay = c.reserve_at_index(10, 4).unwrap();
    assert_eq!(replay, None);
    assert_eq!(c.current_hwm(), 4, "replay must not advance G");
    assert_eq!(c.last_reserve_index(), 10);

    assert_eq!(c.reserve_at_index(7, 4).unwrap(), None);
    assert_eq!(c.current_hwm(), 4);

    let next = c.reserve_at_index(11, 4).unwrap();
    assert_eq!(next, Some((5, 9)));
    assert_eq!(c.current_hwm(), 8);
    assert_eq!(c.last_reserve_index(), 11);
}

#[test]
fn from_persisted_seeds_reserve_cursor_so_replay_is_skipped() {
    let c = ClusterCounter::new(8, 11);
    assert_eq!(c.current_hwm(), 8);
    assert_eq!(c.reserve_at_index(10, 4).unwrap(), None);
    assert_eq!(c.reserve_at_index(11, 4).unwrap(), None);
    assert_eq!(
        c.current_hwm(),
        8,
        "replay below seeded cursor must not advance G"
    );
    assert_eq!(c.reserve_at_index(12, 4).unwrap(), Some((9, 13)));
    assert_eq!(c.current_hwm(), 12);
}

#[test]
fn try_alloc_reserved_drains_exact_range_then_none() {
    let c = ClusterCounter::new(0, 0);
    let (start, end) = c.reserve_from_global(4).unwrap();
    c.set_reserved_batch(start, end);

    let mut got = Vec::new();
    while let Some(s) = c.try_alloc_reserved() {
        got.push(s.as_u32());
    }
    let expect: Vec<u32> = (start..end).collect();
    assert_eq!(got, expect);
    assert!(c.try_alloc_reserved().is_none());
    assert!(c.try_alloc_reserved().is_none());
}

#[test]
fn try_alloc_reserved_range_takes_one_contiguous_run() {
    let c = ClusterCounter::new(0, 0);
    let (start, end) = c.reserve_from_global(10).unwrap();
    c.set_reserved_batch(start, end);

    assert_eq!(c.try_alloc_reserved_range(4), Some(1..=4));
    assert_eq!(c.try_alloc_reserved().map(|s| s.as_u32()), Some(5));
    // Fewer remain than asked for: the run is the rest of the batch.
    assert_eq!(c.try_alloc_reserved_range(100), Some(6..=10));
    assert_eq!(c.try_alloc_reserved_range(1), None);
    assert_eq!(c.try_alloc_reserved_range(0), None);
}

/// A raise retires the unissued part of the reserved batch at or below
/// the new high-water mark, and later reservations carve above it.
#[test]
fn restore_hwm_retires_the_reserved_batch_below_it() {
    let c = ClusterCounter::new(0, 0);
    let (start, end) = c.reserve_from_global(10).unwrap();
    c.set_reserved_batch(start, end);
    assert_eq!(c.try_alloc_reserved().map(|s| s.as_u32()), Some(1));

    c.restore_hwm(6);
    let rest: Vec<u32> = std::iter::from_fn(|| c.try_alloc_reserved())
        .map(|s| s.as_u32())
        .collect();
    assert_eq!(rest, vec![7, 8, 9, 10]);
    assert_eq!(c.reserve_at_index(1, 2).unwrap(), Some((11, 13)));

    c.restore_hwm(100);
    assert!(c.try_alloc_reserved().is_none());
    let (start, _) = c.reserve_at_index(2, 5).unwrap().expect("carved");
    assert!(start > 100, "a carve after a raise starts above it");
}

#[test]
fn empty_registry_has_no_reserved_batch() {
    let c = ClusterCounter::new(0, 0);
    assert!(c.try_alloc_reserved().is_none());
}

#[test]
fn reserve_from_global_overflow_surfaces_typed_error() {
    let c = ClusterCounter::new(u32::MAX - 5, 0);
    let err = c.reserve_from_global(100).unwrap_err();
    assert!(matches!(err, SurrogateAllocError::Exhausted));
    assert!(matches!(
        c.reserve_from_global(1),
        Err(SurrogateAllocError::Exhausted)
    ));
}
