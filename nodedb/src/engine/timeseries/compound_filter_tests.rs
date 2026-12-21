use super::*;

#[test]
fn build_and_lookup() {
    // 10 rows, 2 tag columns: host (col 1) and region (col 2).
    let hosts: Vec<u32> = vec![0, 0, 1, 1, 0, 0, 1, 1, 0, 1]; // 0=web-1, 1=web-2
    let regions: Vec<u32> = vec![0, 0, 0, 1, 1, 0, 1, 0, 1, 1]; // 0=us-east, 1=eu-west

    let columns = vec![(1, hosts.as_slice()), (2, regions.as_slice())];
    let mut idx = CompoundTagIndex::build(&columns, 10).unwrap();

    // host=0 AND region=0 → rows [0, 1, 5]
    let key = vec![(1, 0), (2, 0)];
    let rows = idx.lookup(&key).unwrap();
    assert_eq!(rows, &[0, 1, 5]);

    // host=1 AND region=1 → rows [3, 6, 9]
    let key = vec![(1, 1), (2, 1)];
    let rows = idx.lookup(&key).unwrap();
    assert_eq!(rows, &[3, 6, 9]);
}

#[test]
fn selectivity_check() {
    let hosts: Vec<u32> = (0..10_000).map(|i| (i % 100) as u32).collect();
    let regions: Vec<u32> = (0..10_000).map(|i| (i % 10) as u32).collect();

    let columns = vec![(1, hosts.as_slice()), (2, regions.as_slice())];
    let _idx = CompoundTagIndex::build(&columns, 10_000).unwrap();

    // Use 1000 hosts × 1000 regions = 1M combos. Each combo appears ~0.01 times
    // on average → most combos have 0 or 1 row → high selectivity.
    let hosts2: Vec<u32> = (0..10_000).map(|i| (i % 1000) as u32).collect();
    let regions2: Vec<u32> = (0..10_000).map(|i| (i % 1000) as u32).collect();
    let columns2 = vec![(1, hosts2.as_slice()), (2, regions2.as_slice())];
    let idx2 = CompoundTagIndex::build(&columns2, 10_000).unwrap();

    // (host=42, region=42): only row 42, 1042, 2042, ... = 10 rows.
    // 10/10000 = 0.1% < 1%.
    let key = vec![(1, 42), (2, 42)];
    assert!(idx2.should_use_compound(&key));
}

#[test]
fn hot_combos_tracking() {
    let hosts: Vec<u32> = vec![0, 1, 0, 1];
    let columns = vec![(1, hosts.as_slice())];
    let mut idx = CompoundTagIndex::build(&columns, 4).unwrap();

    let key = vec![(1, 0)];
    idx.lookup(&key);
    idx.lookup(&key);
    idx.lookup(&key);

    let hot = idx.hot_combos(1);
    assert_eq!(hot.len(), 1);
    assert_eq!(hot[0].1, 3); // Queried 3 times.
}

#[test]
fn nonexistent_key() {
    let hosts: Vec<u32> = vec![0, 1, 0, 1];
    let columns = vec![(1, hosts.as_slice())];
    let mut idx = CompoundTagIndex::build(&columns, 4).unwrap();

    let key = vec![(1, 99)]; // Doesn't exist.
    assert!(idx.lookup(&key).is_none());
}

#[test]
fn build_rejects_mismatched_column_lengths() {
    let hosts: Vec<u32> = vec![0, 1, 0];
    let regions: Vec<u32> = vec![0, 1];
    let columns = vec![(1, hosts.as_slice()), (2, regions.as_slice())];

    assert!(matches!(
        CompoundTagIndex::build(&columns, 3),
        Err(crate::Error::BadRequest { .. })
    ));
    assert!(matches!(
        CompoundTagIndex::build(&columns, 2),
        Err(crate::Error::BadRequest { .. })
    ));
}

#[cfg(target_pointer_width = "64")]
#[test]
fn build_rejects_row_count_over_u32_max() {
    let err = CompoundTagIndex::build(&[], (u32::MAX as usize) + 1)
        .err()
        .expect("row_count > u32::MAX must fail");
    assert!(matches!(err, crate::Error::LimitExceeded { .. }));
}

#[test]
fn lookup_bounds_query_stats_and_evicts_lowest_count() {
    let hosts: Vec<u32> = vec![0, 1];
    let columns = vec![(1, hosts.as_slice())];
    let mut idx = CompoundTagIndex::build(&columns, 2).unwrap();

    let hot_key = vec![(1, 0)];
    for _ in 0..10 {
        idx.lookup(&hot_key);
    }

    for i in 1..=(MAX_QUERY_STATS_ENTRIES as u32 + 50) {
        idx.lookup(&vec![(1, i)]);
    }

    assert_eq!(idx.query_stats.len(), MAX_QUERY_STATS_ENTRIES);
    // Hot key must survive cold-key eviction.
    assert_eq!(idx.query_stats.get(&hot_key), Some(&10));

    // Stats tracking remains active after eviction.
    let latest_key = vec![(1, MAX_QUERY_STATS_ENTRIES as u32 + 50)];
    assert_eq!(idx.query_stats.get(&latest_key), Some(&1));
}
