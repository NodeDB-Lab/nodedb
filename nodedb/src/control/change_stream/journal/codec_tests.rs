use super::*;

#[test]
fn keys_and_feeds_round_trip_and_sort_by_position() {
    for partition in [ChangePartition(7), ChangePartition(3)] {
        assert_eq!(decode_partition(&partition_key(partition)), Some(partition));
        let low = row_key(partition, CdcOffset::data_event(0, 5, 1));
        let high = row_key(partition, CdcOffset::data_event(0, 5, 2));
        assert!(low < high);
        assert_eq!(row_position(&high), Some(CdcOffset::data_event(0, 5, 2)));
        let (first, last) = row_bounds(partition);
        assert!(first <= low && high <= last);
    }
    let feed = FeedRecord {
        after: CdcOffset::whole_index(4),
        through: CdcOffset::whole_index(9),
        rows: 3,
    };
    assert_eq!(FeedRecord::decode(&feed.encode()), Some(feed));
}
