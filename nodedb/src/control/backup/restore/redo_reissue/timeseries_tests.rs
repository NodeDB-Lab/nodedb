use super::*;

/// The rows split into chunks of at most `ROWS_PER_CHUNK`, each locking
/// the collection whole.
#[test]
fn rows_chunk_and_lock_the_collection() {
    let target = DatabaseTarget {
        source: crate::types::DatabaseId::DEFAULT,
        dest: crate::types::DatabaseId::DEFAULT,
        restore_id: 1,
        restore_cut: i64::MAX,
        event_source: crate::event::EventSource::Restore,
    };
    let name = target.bare("cpu");
    let rows = vec![Value::Integer(1); ROWS_PER_CHUNK + 1];
    let units = chunk_units(&name, rows).expect("chunks");
    assert_eq!(units.len(), 2);
    assert_eq!(units[0].timeseries, vec!["cpu".to_string()]);
    let redo = TimeseriesRestoreRedo::decode(&units[1].ops[0].payload).expect("restore");
    assert_eq!(redo.collection, "cpu");
}
