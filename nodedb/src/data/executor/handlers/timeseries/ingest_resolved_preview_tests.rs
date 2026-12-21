use super::super::ingest_resolved_test_support::{
    drained_images, install, install_committed, key, resolve, stored_row, wire_events,
};
use crate::bridge::envelope::{ErrorCode, Status};
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::engine::timeseries::resolved_ingest::TsDriftPolicy;

/// Two ingests resolve against the same schema and add different
/// columns. The first installs. The second finds the schema changed,
/// stores nothing and refuses, then resolves again and installs. Each
/// ingest's event equals the row it stored.
#[test]
fn interleaved_ingests_that_add_columns_emit_their_stored_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let mut events = wire_events(&mut core);

    let first = resolve(&core, "metrics alpha=1 1000000000", 1_000);
    let second = resolve(&core, "metrics beta=2 2000000000", 2_000);

    assert_eq!(install(&mut core, &first, 1).status, Status::Ok);
    assert_eq!(drained_images(&mut events), vec![stored_row(&core, 0)]);

    let refused = install(&mut core, &second, 2);
    assert_eq!(refused.status, Status::Error);
    assert_eq!(
        refused.error_code.as_deref(),
        Some(&ErrorCode::OllpRetryRequired)
    );
    assert!(
        drained_images(&mut events).is_empty(),
        "a refusal stores and emits nothing"
    );
    assert_eq!(
        core.columnar_memtables.get(&key()).map(|mt| mt.row_count()),
        Some(1)
    );

    let second = resolve(&core, "metrics beta=2 2000000000", 2_000);
    assert_eq!(install(&mut core, &second, 3).status, Status::Ok);
    assert_eq!(drained_images(&mut events), vec![stored_row(&core, 1)]);
}

/// A committed apply cannot refuse, whatever drift its batch names: it
/// stores each value under its column name, and a column the batch does
/// not name takes its empty value.
#[test]
fn an_apply_by_name_install_stores_values_under_their_columns() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());

    let first = resolve(&core, "metrics alpha=1 1000000000", 1_000);
    let second = resolve(&core, "metrics beta=2 2000000000", 2_000);
    let by_name = second.clone().with_drift(TsDriftPolicy::ApplyByName);
    assert_eq!(install(&mut core, &first, 1).status, Status::Ok);
    assert_eq!(install_committed(&mut core, &second, 2).status, Status::Ok);
    assert_eq!(install(&mut core, &by_name, 3).status, Status::Ok);
    assert_eq!(
        core.columnar_memtables.get(&key()).map(|mt| mt.row_count()),
        Some(3)
    );

    let rmpv::Value::Map(fields) = stored_row(&core, 1) else {
        panic!("a stored row is a map");
    };
    let field = |name: &str| {
        fields
            .iter()
            .find(|(key, _)| key.as_str() == Some(name))
            .map(|(_, value)| value.clone())
    };
    assert_eq!(field("beta"), Some(rmpv::Value::F64(2.0)));
    assert!(
        matches!(field("alpha"), Some(rmpv::Value::Nil)),
        "a column the batch does not name is empty"
    );
}
