use nodedb_types::timeseries::{PartitionInterval, PartitionMeta, TieredPartitionConfig};

use super::*;

fn test_config() -> TieredPartitionConfig {
    let mut cfg = TieredPartitionConfig::origin_defaults();
    cfg.partition_by = PartitionInterval::Duration(86_400_000); // 1d
    cfg
}

fn entry(dir: &str, min_ts: i64, state: PartitionState) -> PartitionEntry {
    PartitionEntry {
        meta: PartitionMeta {
            min_ts,
            max_ts: min_ts + 10,
            row_count: 10,
            size_bytes: 100,
            schema_version: 1,
            state,
            interval_ms: 86_400_000,
            last_flushed_wal_lsn: 1,
            column_stats: std::collections::HashMap::new(),
            max_system_ts: 0,
            ended_at: None,
        },
        dir_name: dir.to_string(),
    }
}

/// The sources leave, the merged partition joins, and a partition that
/// shares the merged `min_ts` but is no source stays reachable.
#[test]
fn install_merge_replaces_only_the_sources() {
    let mut reg = PartitionRegistry::new(test_config());
    reg.insert_partition(entry("ts-a", 100, PartitionState::Sealed));
    reg.insert_partition(entry("ts-b", 105, PartitionState::Sealed));
    reg.insert_partition(entry("ts-other", 100, PartitionState::Sealed));

    reg.install_merge(
        entry("ts-merged", 100, PartitionState::Merged),
        &["ts-a".to_string(), "ts-b".to_string()],
    );

    let mut names: Vec<&str> = reg.iter().map(|(_, e)| e.dir_name.as_str()).collect();
    names.sort_unstable();
    assert_eq!(names, vec!["ts-merged", "ts-other"]);
}

#[test]
fn purge_removes_deleted_entries() {
    let mut reg = PartitionRegistry::new(test_config());
    reg.insert_partition(entry("ts-a", 100, PartitionState::Sealed));
    let b = reg.insert_partition(entry("ts-b", 200, PartitionState::Sealed));
    reg.mark_deleted(&b);
    assert_eq!(reg.purge_deleted(), vec!["ts-b".to_string()]);
    assert_eq!(reg.partition_count(), 1);
}
