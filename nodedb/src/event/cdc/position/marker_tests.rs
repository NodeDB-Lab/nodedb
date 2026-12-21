use super::*;

#[test]
fn marker_round_trips() {
    let marker = ChangePositionMarker {
        apply_key: 0xDEAD_BEEF,
        position: ReplicatedPosition {
            epoch: 3,
            group_id: 7,
            log_index: 1_234,
        },
    };
    assert_eq!(
        ChangePositionMarker::from_bytes(&marker.to_bytes()),
        Ok(marker)
    );
}

#[test]
fn a_short_payload_is_refused() {
    assert_eq!(
        ChangePositionMarker::from_bytes(&[0u8; 24]),
        Err(MarkerDecodeError { len: 24 })
    );
}

/// A tail rides after the head: the head reads as before, and the tail
/// reads back whole. A payload with no tail has none.
#[test]
fn a_tail_round_trips_after_the_head() {
    let marker = ChangePositionMarker {
        apply_key: 9,
        position: ReplicatedPosition {
            epoch: 1,
            group_id: 2,
            log_index: 3,
        },
    };
    let rows = MarkerChanges::Rows(vec![RedoRowChange {
        collection: "orders".into(),
        row: "o1".into(),
        kind: crate::wal::RedoRowKind::Update,
    }]);
    let payload = marker.with_changes(&rows).expect("encode");
    assert_eq!(ChangePositionMarker::from_bytes(&payload), Ok(marker));
    assert_eq!(
        MarkerChanges::of_payload(&payload).expect("decode"),
        Some(rows)
    );
    let withheld = marker
        .with_changes(&MarkerChanges::Withheld)
        .expect("encode");
    assert_eq!(
        MarkerChanges::of_payload(&withheld).expect("decode"),
        Some(MarkerChanges::Withheld)
    );
    assert_eq!(
        MarkerChanges::of_payload(&marker.to_bytes()).expect("decode"),
        None
    );
}
