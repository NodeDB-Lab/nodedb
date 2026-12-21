use nodedb_types::timeseries::{PartitionInterval, TieredPartitionConfig};

use super::*;

fn test_config() -> TieredPartitionConfig {
    let mut cfg = TieredPartitionConfig::origin_defaults();
    cfg.partition_by = PartitionInterval::Duration(86_400_000); // 1d
    cfg.merge_after_ms = 7 * 86_400_000;
    cfg.merge_count = 3;
    cfg.retention_period_ms = 30 * 86_400_000;
    cfg
}

#[test]
fn query_partitions_pruning() {
    let mut reg = PartitionRegistry::new(test_config());
    let day_ms = 86_400_000i64;
    for d in 1..=10 {
        let (_, _) = reg.get_or_create_partition(d * day_ms);
    }

    // Query days 3-5.
    let range = TimeRange::new(3 * day_ms, 5 * day_ms + day_ms - 1);
    let results = reg.query_partitions(&range, VersionCut::Current);
    assert_eq!(results.len(), 3);
}

/// A partition a TRUNCATE ended at 100 answers a read before 100 and an
/// audit read, and no current read.
#[test]
fn an_ended_partition_answers_reads_before_its_end() {
    let mut reg = PartitionRegistry::new(test_config());
    let day_ms = 86_400_000i64;
    let dir = reg.get_or_create_partition(day_ms).0.dir_name.clone();
    reg.get_or_create_partition(2 * day_ms);
    let key = reg.key_of_dir(&dir).expect("registered");
    if let Some(entry) = reg.partitions.get_mut(&key) {
        entry.meta.ended_at = Some(100);
    }
    let range = TimeRange::new(0, 10 * day_ms);
    assert_eq!(reg.query_partitions(&range, VersionCut::Current).len(), 1);
    assert_eq!(reg.query_partitions(&range, VersionCut::At(99)).len(), 2);
    assert_eq!(reg.query_partitions(&range, VersionCut::At(100)).len(), 1);
    assert_eq!(reg.query_partitions(&range, VersionCut::All).len(), 2);
    assert_eq!(reg.current_partitions().count(), 1);
}

#[test]
fn find_expired() {
    let mut reg = PartitionRegistry::new(test_config());
    let day_ms = 86_400_000i64;

    for d in 1..=5 {
        let start = d * day_ms;
        let dir = reg.get_or_create_partition(start).0.dir_name.clone();
        let key = reg.key_of_dir(&dir).expect("registered");
        // Manually set max_ts so retention check works.
        if let Some(entry) = reg.partitions.get_mut(&key) {
            entry.meta.max_ts = start + day_ms - 1;
        }
    }

    // 40 days later, retention=30d → days 1-9 expired (but only 1-5 exist).
    let now = 40 * day_ms;
    let expired = reg.find_expired(now, false);
    assert_eq!(expired.len(), 5);
}
