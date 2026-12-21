use super::*;

fn make_segments(n: usize) -> Vec<SegmentMeta> {
    (0..n)
        .map(|i| SegmentMeta {
            path: PathBuf::from(format!("seg-{i}.dat")),
            size_bytes: 10 * 1024 * 1024, // 10 MiB each.
            min_lsn: (i * 1000) as u64,
            max_lsn: ((i + 1) * 1000 - 1) as u64,
            live_entries: 900,
            tombstone_entries: 100,
            created_at: 0,
        })
        .collect()
}

#[test]
fn select_segments_respects_min_count() {
    let segments = make_segments(2);
    let config = CompactionConfig {
        min_segments_to_compact: 4,
        ..Default::default()
    };
    let selected = select_segments_for_compaction(&segments, &config);
    assert!(selected.is_empty()); // Not enough segments.
}

#[test]
fn select_segments_picks_small_and_tombstoned() {
    let segments = make_segments(6);
    let config = CompactionConfig {
        min_segments_to_compact: 4,
        max_segments_per_pass: 4,
        target_segment_bytes: 256 * 1024 * 1024,
        tombstone_ratio_threshold: 0.05, // Low threshold → all segments qualify.
    };
    let selected = select_segments_for_compaction(&segments, &config);
    assert_eq!(selected.len(), 4); // Capped at max_segments_per_pass.
}

#[test]
fn plan_compaction_output() {
    let segments = make_segments(3);
    let result = plan_compaction(&segments, Path::new("/tmp")).unwrap();
    assert_eq!(result.input_segments.len(), 3);
    assert_eq!(result.min_lsn, 0);
    assert_eq!(result.max_lsn, 2999);
    assert!(result.tombstones_removed > 0);
}

#[test]
fn hnsw_merge_drops_tombstones() {
    let seg1 = vec![
        (vec![1.0, 0.0], false),
        (vec![2.0, 0.0], true), // tombstoned
        (vec![3.0, 0.0], false),
    ];
    let seg2 = vec![
        (vec![4.0, 0.0], false),
        (vec![5.0, 0.0], true), // tombstoned
    ];
    let (merged, dropped) = merge_hnsw_vectors(&[seg1, seg2]);
    assert_eq!(merged.len(), 3); // 5 total - 2 tombstoned = 3.
    assert_eq!(dropped, 2);
}

#[test]
fn tombstone_ratio() {
    let seg = SegmentMeta {
        path: PathBuf::from("test.dat"),
        size_bytes: 1000,
        min_lsn: 0,
        max_lsn: 100,
        live_entries: 700,
        tombstone_entries: 300,
        created_at: 0,
    };
    let ratio = seg.tombstone_ratio();
    assert!((ratio - 0.3).abs() < 0.01);
    assert!(seg.needs_compaction(0.25));
    assert!(!seg.needs_compaction(0.35));
}
