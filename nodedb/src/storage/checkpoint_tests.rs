use super::*;

#[test]
fn incremental_flush() {
    let config = CheckpointConfig {
        flush_fraction: 0.10,
        tick_interval: Duration::from_millis(0), // No delay for test.
        ..Default::default()
    };
    let mut coord = CheckpointCoordinator::new(config);

    coord.mark_dirty("sparse", 100);
    coord.mark_dirty("vector", 50);

    let plan = coord.tick();
    assert!(!plan.is_empty());
    // Sparse: 10% of 100 = 10 pages.
    let sparse_flush = plan.iter().find(|(e, _)| e == "sparse").unwrap().1;
    assert_eq!(sparse_flush, 10);

    // Record flush.
    coord.record_flush("sparse", sparse_flush);
    assert_eq!(
        coord
            .engines
            .iter()
            .find(|e| e.engine_name == "sparse")
            .unwrap()
            .dirty_pages,
        90
    );
}

#[test]
fn force_flush_over_threshold() {
    let config = CheckpointConfig {
        force_flush_threshold: 50,
        tick_interval: Duration::from_millis(0),
        ..Default::default()
    };
    let mut coord = CheckpointCoordinator::new(config);
    coord.mark_dirty("sparse", 100); // Over threshold.

    let plan = coord.tick();
    let sparse_flush = plan.iter().find(|(e, _)| e == "sparse").unwrap().1;
    assert_eq!(sparse_flush, 100); // Force full flush.
}

#[test]
fn clean_after_all_flushed() {
    let config = CheckpointConfig {
        flush_fraction: 1.0, // Flush everything.
        tick_interval: Duration::from_millis(0),
        ..Default::default()
    };
    let mut coord = CheckpointCoordinator::new(config);
    coord.mark_dirty("sparse", 50);

    let plan = coord.tick();
    for (engine, count) in &plan {
        coord.record_flush(engine, *count);
    }
    assert!(coord.is_clean());
}

/// Every engine a handler can name must be registered, or its `mark_dirty`
/// lands nowhere and its writes are never scheduled for flushing — the
/// silent-no-op failure `TRACKED_ENGINES` exists to prevent.
#[test]
fn every_tracked_engine_accepts_dirty_pages() {
    let config = CheckpointConfig {
        tick_interval: Duration::from_millis(0),
        ..Default::default()
    };
    for engine in TRACKED_ENGINES {
        let mut coord = CheckpointCoordinator::new(config.clone());
        coord.mark_dirty(engine, 100);
        assert_eq!(
            coord.total_dirty_pages(),
            100,
            "mark_dirty({engine}) was silently dropped — engine not registered"
        );
        let plan = coord.tick();
        assert!(
            plan.iter().any(|(e, _)| e == engine),
            "{engine} marked dirty but absent from the flush plan"
        );
    }
}
