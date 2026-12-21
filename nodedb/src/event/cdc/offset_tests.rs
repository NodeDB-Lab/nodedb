use super::*;

#[test]
fn offsets_order_by_epoch_then_index_then_sequence() {
    assert!(CdcOffset::new(10, 2) > CdcOffset::new(10, 1));
    assert!(CdcOffset::new(11, 0) > CdcOffset::new(10, u64::MAX));
    assert!(CdcOffset::whole_index(10) > CdcOffset::data_event(0, 10, 7));
    assert!(CdcOffset::whole_index(10) < CdcOffset::data_event(0, 11, 1));
    // A move to a new data group restarts the index but raises the epoch.
    assert!(CdcOffset::data_event(1, 3, 1) > CdcOffset::data_event(0, 9_000, 4));
}

#[test]
fn a_correction_sorts_between_its_event_and_the_next_event() {
    let first = CdcOffset::data_event(0, 5, 1);
    let second = CdcOffset::data_event(0, 5, 2);
    assert!(first < first.correction());
    assert!(first.correction() < second);
    assert_eq!(first.correction().ordinal(), first.ordinal());
    assert_eq!(second.ordinal(), 2);
}

#[test]
fn equal_positions_from_two_replicas_compare_equal() {
    let leader = CdcOffset::data_event(2, 42, 3);
    let follower = CdcOffset::data_event(2, 42, 3);
    assert_eq!(leader, follower);
    assert_eq!(leader.cmp(&follower), std::cmp::Ordering::Equal);
}

#[test]
fn parses_canonical_and_whole_write_tokens() {
    assert_eq!("1:12:3".parse(), Ok(CdcOffset::at(1, 12, 3)));
    assert_eq!("0:12".parse(), Ok(CdcOffset::whole_index(12)));
    assert!("12".parse::<CdcOffset>().is_err());
    let error = "0:12:bad".parse::<CdcOffset>().unwrap_err();
    assert!(error.to_string().contains("<epoch>:<index>:<sequence>"));
    assert!(":3".parse::<CdcOffset>().is_err());
}

#[test]
fn token_round_trips() {
    let offset = CdcOffset::at(3, 9, 4);
    assert_eq!(offset.token().parse(), Ok(offset));
}
