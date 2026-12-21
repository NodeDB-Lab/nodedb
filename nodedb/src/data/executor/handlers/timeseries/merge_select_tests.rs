use nodedb_types::timeseries::{PartitionMeta, TieredPartitionConfig};

use super::*;

const HOUR: i64 = 3_600_000;

fn entry(name: &str, min_ts: i64, rows: u64, lsn: u64, system: i64) -> PartitionEntry {
    PartitionEntry {
        meta: PartitionMeta {
            min_ts,
            max_ts: min_ts + 10,
            row_count: rows,
            size_bytes: 0,
            schema_version: 1,
            state: PartitionState::Sealed,
            interval_ms: HOUR as u64,
            last_flushed_wal_lsn: lsn,
            column_stats: std::collections::HashMap::new(),
            max_system_ts: system,
            ended_at: None,
        },
        dir_name: name.to_string(),
    }
}

fn registry(entries: Vec<PartitionEntry>) -> PartitionRegistry {
    let mut reg = PartitionRegistry::new(TieredPartitionConfig::origin_defaults());
    for e in entries {
        reg.insert_partition(e);
    }
    reg
}

fn bounds(now_ms: i64) -> MergeBounds {
    MergeBounds {
        now_ms,
        quiet_ms: 1_000,
        max_rows: 1_000,
        bitemporal: false,
        force: false,
    }
}

fn names(groups: &[Vec<PartitionEntry>]) -> Vec<Vec<&str>> {
    groups
        .iter()
        .map(|g| g.iter().map(|e| e.dir_name.as_str()).collect())
        .collect()
}

/// Two partitions of one ended interval merge, in flush order. A lone
/// partition of another interval does not.
#[test]
fn an_interval_with_late_rows_merges() {
    let reg = registry(vec![
        entry("ts-late", 5, 10, 2, 0),
        entry("ts-first", 0, 10, 1, 0),
        entry("ts-next", HOUR, 10, 3, 0),
    ]);
    let groups = merge_groups(&reg, bounds(3 * HOUR));
    assert_eq!(names(&groups), vec![vec!["ts-first", "ts-late"]]);
}

/// A partition a TRUNCATE ended never merges with one it did not end, so
/// the end keeps covering exactly the rows it ended. The names avoid the
/// installed-partition prefix, which the merge never takes.
#[test]
fn a_truncate_end_splits_an_interval() {
    let mut ended = entry("ts-cut", 0, 10, 1, 0);
    ended.meta.ended_at = Some(50);
    let mut ended_too = entry("ts-cut-too", 2, 10, 2, 0);
    ended_too.meta.ended_at = Some(50);
    let reg = registry(vec![ended, ended_too, entry("ts-current", 1, 10, 3, 0)]);
    let groups = merge_groups(&reg, bounds(3 * HOUR));
    assert_eq!(names(&groups), vec![vec!["ts-cut", "ts-cut-too"]]);
}

/// An installed ended partition never merges, even with a partition of
/// the same interval and end.
#[test]
fn an_installed_ended_partition_never_merges() {
    let mut installed = entry("ts-ended-0_10_e50", 0, 10, 1, 0);
    installed.meta.ended_at = Some(50);
    let mut cut = entry("ts-cut", 2, 10, 2, 0);
    cut.meta.ended_at = Some(50);
    let reg = registry(vec![installed, cut]);
    assert!(merge_groups(&reg, bounds(3 * HOUR)).is_empty());
}

/// An interval that ended less than the quiet window ago waits, unless
/// the compaction is forced.
#[test]
fn a_recent_interval_waits_for_the_quiet_window() {
    let reg = registry(vec![entry("ts-a", 0, 10, 1, 0), entry("ts-b", 1, 10, 2, 0)]);
    assert!(merge_groups(&reg, bounds(HOUR + 10)).is_empty());
    let forced = MergeBounds {
        force: true,
        ..bounds(HOUR + 10)
    };
    assert_eq!(merge_groups(&reg, forced).len(), 1);
}

#[test]
fn the_row_cap_splits_an_interval() {
    let reg = registry(vec![
        entry("ts-a", 0, 600, 1, 0),
        entry("ts-b", 1, 300, 2, 0),
        entry("ts-c", 2, 600, 3, 0),
        entry("ts-d", 3, 300, 4, 0),
    ]);
    let groups = merge_groups(&reg, bounds(3 * HOUR));
    assert_eq!(
        names(&groups),
        vec![vec!["ts-a", "ts-b"], vec!["ts-c", "ts-d"]]
    );
}

/// On a bitemporal collection, partitions whose system times lie more
/// than one interval apart do not merge.
#[test]
fn bitemporal_system_times_bound_a_group() {
    let reg = registry(vec![
        entry("ts-a", 0, 10, 1, 0),
        entry(
            "ts-b",
            1,
            10,
            2,
            nodedb_types::ms_to_ordinal_upper(10 * HOUR),
        ),
    ]);
    let mut b = bounds(3 * HOUR);
    assert_eq!(merge_groups(&reg, b).len(), 1);
    b.bitemporal = true;
    assert!(merge_groups(&reg, b).is_empty());
}
