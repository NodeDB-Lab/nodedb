use super::*;

#[test]
fn a_key_round_trips_and_sorts_by_partition_then_position() {
    let origin = |partition, index, ordinal| PublishOrigin {
        partition,
        position: CdcOffset::data_event(0, index, ordinal),
    };
    let first = origin(3, 7, 1);
    assert_eq!(origin_of_key(&key_bytes(&first)), Some(first));
    assert!(key_bytes(&origin(3, 7, 2)) > key_bytes(&first));
    assert!(key_bytes(&origin(3, 8, 1)) > key_bytes(&origin(3, 7, 2)));
    assert!(key_bytes(&origin(4, 1, 1)) > key_bytes(&origin(3, 8, 1)));
    assert_eq!(origin_of_key(&[0u8; 3]), None);
}

/// A stamped message is named by its stamp alone, and a message no apply
/// stamped names no origin.
#[test]
fn a_message_is_named_by_its_stamp() {
    use crate::event::topic::committed::event::tests::publish;

    let mut stamped = publish("feed", "a");
    stamped.position = Some(crate::wal::PublishPosition {
        partition: 9,
        epoch: 2,
        index: 500,
    });
    assert_eq!(
        origin_of_event(0, &stamped),
        Some(PublishOrigin {
            partition: 9,
            position: CdcOffset::data_event(2, 500, 1),
        })
    );
    assert_eq!(origin_of_event(1, &publish("feed", "a")), None);
}
