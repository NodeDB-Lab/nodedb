use super::*;
use crate::wal::RowSourceIndex;

fn group(collection: &str, source: EventSource, rows: &[&str]) -> RedoRowSource {
    RedoRowSource {
        collection: collection.into(),
        event_source: source.wal_code(),
        rows: rows.iter().map(|row| row.to_string()).collect(),
    }
}

#[test]
fn spilled_groups_answer_as_the_whole_record_index() {
    let groups = vec![
        group("a", EventSource::Trigger, &["r1", "r2"]),
        group("b", EventSource::Deferred, &[]),
        group("a", EventSource::User, &["r2"]),
        RedoRowSource {
            collection: "c".into(),
            event_source: 0,
            rows: Vec::new(),
        },
        group("b", EventSource::Trigger, &["r9"]),
    ];
    let whole = RowSourceIndex::new(&groups);
    let dir = tempfile::tempdir().expect("tempdir");
    let mut space = SpillSpace::new(dir.path().join("rows"), "test", 0);
    let mut held = HeldRowSources::default();
    for (index, group) in groups.into_iter().enumerate() {
        held.add(group);
        if index % 2 == 0 {
            held.spill(&mut space).expect("spill");
        }
    }
    for collection in ["a", "b", "c", "d"] {
        for row in ["r1", "r2", "r9", "r0"] {
            assert_eq!(
                held.source_of(collection, row, space.reader())
                    .expect("lookup"),
                whole.source_of(collection, row),
                "{collection}/{row}"
            );
        }
    }
}

#[test]
fn a_row_source_key_round_trips() {
    let key = ("orders".to_string(), "o1".to_string());
    let bytes = zerompk::to_msgpack_vec(&key).expect("encode");
    let back: (String, String) = zerompk::from_msgpack(&bytes).expect("decode");
    assert_eq!(back, key);
}
