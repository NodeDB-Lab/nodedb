use super::*;

fn redo() -> ColumnarRestoreRedo {
    let version = |row: u8, sys_from, sys_to| ColumnarRestoreVersion {
        row: vec![row],
        sys_from,
        sys_to,
    };
    ColumnarRestoreRedo {
        collection: "metrics".into(),
        schema_bytes: Vec::new(),
        surrogate: 4,
        versions: vec![version(1, 10, Some(20)), version(2, 20, None)],
    }
}

/// A client write after the cut survives: nothing installs. A
/// destination at or below the cut gets the backup's versions above it,
/// or the backup's state again above it.
#[test]
fn the_plan_picks_the_versions_the_install_writes() {
    assert_eq!(apply_plan(redo(), KeyRestore::Keep), None);
    let tail = apply_plan(redo(), KeyRestore::Versions { from: 1 }).expect("tail");
    assert_eq!(
        tail.versions
            .iter()
            .map(|v| (v.sys_from, v.sys_to))
            .collect::<Vec<_>>(),
        vec![(20, None)]
    );
    let again = apply_plan(redo(), KeyRestore::SetAgain { at: 500 }).expect("again");
    assert_eq!(again.versions.len(), 1);
    assert_eq!(again.versions[0].row, vec![2]);
    assert_eq!(
        (again.versions[0].sys_from, again.versions[0].sys_to),
        (500, None)
    );
}

/// A key the backup ends absent is set again as `[at, at)`.
#[test]
fn an_absent_key_is_set_again_as_a_zero_width_version() {
    let mut ended = redo();
    ended.versions.pop();
    let again = apply_plan(ended, KeyRestore::SetAgain { at: 500 }).expect("again");
    assert_eq!(
        (again.versions[0].sys_from, again.versions[0].sys_to),
        (500, Some(500))
    );
}

/// Versions at or below the cut are re-asserted; a write after it
/// survives (`plan_key` against the batch's spans).
#[test]
fn a_restored_key_follows_the_cut_rule() {
    let s = spans(&redo());
    assert_eq!(
        plan_key(&s, Some(3_001), true, 5_000, 3_000),
        KeyRestore::Keep
    );
    assert_eq!(
        plan_key(&s, Some(2_500), true, 5_000, 3_000),
        KeyRestore::SetAgain { at: 5_000 }
    );
}

/// Against a real engine: a client write after the cut keeps the key,
/// and a destination version at or below it gets the backup's row again.
#[test]
fn a_columnar_key_against_the_destination_engine() {
    use nodedb_columnar::MutationEngine;
    use nodedb_columnar::pk_index::encode_pk;
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
    use nodedb_types::value::Value;

    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("v", ColumnType::Int64),
    ])
    .expect("schema");
    let row = |v: i64| vec![Value::Integer(1), Value::Integer(v)];
    let pk = encode_pk(&Value::Integer(1));
    let backup = [BackedUpSpan {
        sys_from: 10,
        sys_to: None,
    }];
    let cut = 3_000;

    // A client write after the cut survives.
    let mut after = MutationEngine::new("m".into(), schema.clone());
    after
        .install_version(&row(7), None, 3_500, None)
        .expect("write");
    let (newest, live) = after.key_newest_ordinal(&pk);
    assert_eq!(
        plan_key(&backup, newest, live, 5_000, cut),
        KeyRestore::Keep
    );

    // A write at or below the cut is set again to the backup's row.
    let mut before = MutationEngine::new("m".into(), schema);
    before
        .install_version(&row(7), None, 2_500, None)
        .expect("write");
    let (newest, live) = before.key_newest_ordinal(&pk);
    let KeyRestore::SetAgain { at } = plan_key(&backup, newest, live, 5_000, cut) else {
        panic!("the backup's row is set again");
    };
    before
        .install_version(&row(42), None, at, None)
        .expect("set again");
    let current = before
        .scan_memtable_versions(nodedb_columnar::VersionCut::Current)
        .map(|r| r.map(|(_, _, values)| values))
        .collect::<Result<Vec<_>, _>>()
        .expect("read");
    assert_eq!(current, vec![row(42)]);
}
