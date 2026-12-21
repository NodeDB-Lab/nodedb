use super::super::index_format::{
    KvCheckpointFieldIndex, KvCheckpointSortColumn, KvCheckpointSortedIndex,
};
use super::*;

fn sorted_dto(direction: &str, window_type: &str) -> KvCheckpointSortedIndex {
    KvCheckpointSortedIndex {
        name: "lb".into(),
        collection: "scores".into(),
        key_column: "player_id".into(),
        sort_columns: vec![KvCheckpointSortColumn {
            name: "score".into(),
            direction: direction.into(),
        }],
        window_type: window_type.into(),
        window_timestamp_column: String::new(),
        window_start_ms: 0,
        window_end_ms: 0,
        entries: Vec::new(),
    }
}

/// An unknown direction must fail the whole generation. `build_sorted_index_def`
/// treats every non-"DESC" spelling as ascending, so accepting one would
/// silently invert a leaderboard rather than fall back to a WAL replay.
#[test]
fn unknown_sort_direction_is_refused() {
    let raw = KvCheckpointIndexes {
        sorted: vec![sorted_dto("SIDEWAYS", "")],
        ..Default::default()
    };
    let err = decode_kv_indexes(&raw)
        .expect_err("unknown direction must be refused")
        .to_string();
    assert!(
        err.contains("SIDEWAYS"),
        "error must name the bad value: {err}"
    );
}

/// Same for an unknown window type, which would otherwise read as
/// unwindowed and widen the index to every entry it holds.
#[test]
fn unknown_window_type_is_refused() {
    let raw = KvCheckpointIndexes {
        sorted: vec![sorted_dto("DESC", "FORTNIGHTLY")],
        ..Default::default()
    };
    let err = decode_kv_indexes(&raw)
        .expect_err("unknown window type must be refused")
        .to_string();
    assert!(
        err.contains("FORTNIGHTLY"),
        "error must name the bad value: {err}"
    );
}

#[test]
fn composite_with_mismatched_positions_is_refused() {
    let raw = KvCheckpointIndexes {
        composites: vec![super::super::index_format::KvCheckpointCompositeIndex {
            fields: vec!["a".into(), "b".into()],
            field_positions: vec![0],
            complete: true,
            entries: Vec::new(),
        }],
        ..Default::default()
    };
    assert!(decode_kv_indexes(&raw).is_err());
}

/// Buckets hold one key with many primary keys; the installer wants pairs.
#[test]
fn buckets_flatten_to_every_pair() {
    let raw = KvCheckpointIndexes {
        fields: vec![KvCheckpointFieldIndex {
            field: "region".into(),
            field_position: 0,
            complete: false,
            entries: vec![KvCheckpointIndexEntry {
                key: b"us".to_vec(),
                primary_keys: vec![b"k1".to_vec(), b"k2".to_vec()],
            }],
        }],
        ..Default::default()
    };
    let decoded = decode_kv_indexes(&raw).expect("decode");
    assert_eq!(decoded.fields[0].entries.len(), 2);
    assert_eq!(decoded.fields[0].entries[0].0, b"us".to_vec());
    assert_eq!(
        decoded.fields[0].coverage,
        IndexCoverage::SinceRegistration,
        "a partial index must come back partial"
    );
}
