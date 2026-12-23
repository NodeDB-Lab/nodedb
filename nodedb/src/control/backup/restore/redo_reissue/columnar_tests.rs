use nodedb_types::columnar::RestoredVersion;

use super::*;

fn decoded() -> DecodedColumnarRows {
    let row = |id: i64, v: i64| {
        Value::Object(
            [
                ("id".to_string(), Value::Integer(id)),
                ("v".to_string(), Value::Integer(v)),
            ]
            .into_iter()
            .collect(),
        )
    };
    let version = |sys_from, sys_to| RestoredVersion {
        sys_from,
        sys_to,
        clone_copy: false,
    };
    DecodedColumnarRows {
        rows: vec![row(1, 10), row(2, 20), row(1, 11)],
        surrogates: vec![Surrogate::new(5), Surrogate::new(6), Surrogate::new(5)],
        versions: vec![version(10, Some(30)), version(20, None), version(30, None)],
        schema_bytes: Vec::new(),
    }
}

/// Each key keeps every version, ascending by `sys_from`.
#[test]
fn versions_group_by_key_in_order() {
    let keys = key_versions("m", decoded(), None, &[]).expect("group");
    assert_eq!(keys.len(), 2);
    let first = &keys[&(Surrogate::new(5), Some("1".to_string()))];
    assert_eq!(
        first
            .iter()
            .map(|v| (v.sys_from, v.sys_to))
            .collect::<Vec<_>>(),
        vec![(10, Some(30)), (30, None)]
    );
}

/// A key's unit carries one `columnar_restore` sub-record and locks the
/// key's surrogate.
#[test]
fn a_key_unit_locks_its_surrogate() {
    let target = DatabaseTarget {
        source: crate::types::DatabaseId::DEFAULT,
        dest: crate::types::DatabaseId::DEFAULT,
        restore_id: 1,
        restore_cut: i64::MAX,
        event_source: crate::event::EventSource::Restore,
    };
    let name = target.bare("metrics");
    let mut keys = key_versions("metrics", decoded(), None, &[]).expect("group");
    let versions = keys
        .remove(&(Surrogate::new(5), Some("1".to_string())))
        .expect("key 5");
    let unit = key_unit(&name, &[], Surrogate::new(9), b"1", versions).expect("unit");
    let redo = ColumnarRestoreRedo::decode(&unit.ops[0].payload).expect("columnar_restore");
    assert_eq!(redo.surrogate, 9);
    assert_eq!(redo.versions.len(), 2);
    assert_eq!(unit.columnar_keys[0].surrogate, 9);
    assert_eq!(unit.identities[0].surrogate, Surrogate::new(9));
}

/// A key binds the key the backup binds its surrogate to, else the key
/// its rows name, else none, and then it takes a fresh surrogate.
#[test]
fn a_key_binds_its_bind_then_its_row_key() {
    let mut keys = key_versions("m", decoded(), None, &[]).expect("group");
    let keyless = Value::Object([("v".to_string(), Value::Integer(1))].into_iter().collect());
    keys.insert(
        (Surrogate::new(7), row_key(&keyless, None, &[])),
        Vec::new(),
    );
    let pks: HashMap<u32, &[u8]> = [(6, b"bound".as_slice())].into_iter().collect();
    let bindings: Vec<RowKey> = key_bindings(keys, &pks)
        .into_iter()
        .map(|(key, _)| key)
        .collect();
    assert_eq!(
        bindings,
        [
            RowKey::Carried(b"1".to_vec()),
            RowKey::Carried(b"bound".to_vec()),
            RowKey::Keyless,
        ]
    );
}

/// Two keys under one backed-up surrogate stay two keys, and each binds the
/// key its own rows name. Rejects one unit that holds both rows under the
/// bind's key.
/// Red when `key_versions` groups by surrogate alone, or when `key_bindings`
/// gives a shared surrogate the backup's bind.
#[test]
fn two_keys_under_one_surrogate_bind_their_own_keys() {
    let mut rows = decoded();
    rows.surrogates = vec![Surrogate::new(5); 3];
    let keys = key_versions("m", rows, None, &[]).expect("group");
    let pks: HashMap<u32, &[u8]> = [(5, b"1".as_slice())].into_iter().collect();
    let bindings: Vec<(RowKey, usize)> = key_bindings(keys, &pks)
        .into_iter()
        .map(|(key, versions)| (key, versions.len()))
        .collect();
    assert_eq!(
        bindings,
        [
            (RowKey::Carried(b"1".to_vec()), 2),
            (RowKey::Carried(b"2".to_vec()), 1),
        ]
    );
}

/// The declared primary key names a row's key in place of `id`.
#[test]
fn the_declared_primary_key_names_the_row_key() {
    let row = Value::Object(
        [
            ("id".to_string(), Value::Integer(1)),
            ("sensor".to_string(), Value::String("s-9".into())),
        ]
        .into_iter()
        .collect(),
    );
    assert_eq!(row_key(&row, Some("sensor"), &[]).as_deref(), Some("s-9"));
    assert_eq!(row_key(&row, None, &[]).as_deref(), Some("1"));
}

/// A composite key names a row by every key column, as INSERT binds it.
#[test]
fn a_composite_key_names_the_row_key_by_every_key_column() {
    let row = Value::Object(
        [
            ("region".to_string(), Value::String("eu".into())),
            ("id".to_string(), Value::Integer(2)),
        ]
        .into_iter()
        .collect(),
    );
    let columns = vec!["region".to_string(), "id".to_string()];
    assert_eq!(
        row_key(&row, Some("region"), &columns),
        Some("2:eu1:2".to_string())
    );
    let partial = Value::Object(
        [("region".to_string(), Value::String("eu".into()))]
            .into_iter()
            .collect(),
    );
    assert_eq!(row_key(&partial, Some("region"), &columns), None);
}
