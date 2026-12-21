use nodedb_types::timeseries::{PartitionMeta, PartitionState};

use super::*;

#[test]
fn a_listing_carries_every_reported_field() {
    let entry = PartitionEntry {
        meta: PartitionMeta {
            min_ts: 10,
            max_ts: 20,
            row_count: 3,
            size_bytes: 512,
            schema_version: 1,
            state: PartitionState::Sealed,
            interval_ms: 86_400_000,
            last_flushed_wal_lsn: 0,
            column_stats: std::collections::HashMap::new(),
            max_system_ts: 0,
            ended_at: None,
        },
        dir_name: "ts-a".to_string(),
    };
    let listing = PartitionListing::from_entry(&entry);
    assert_eq!(listing.name, "ts-a");
    assert_eq!(listing.state, "Sealed");
    assert_eq!((listing.min_ts, listing.max_ts), (10, 20));
    assert_eq!(listing.row_count, 3);
    assert_eq!(listing.size_bytes, 512);
    assert_eq!(listing.interval_ms, 86_400_000);
}
