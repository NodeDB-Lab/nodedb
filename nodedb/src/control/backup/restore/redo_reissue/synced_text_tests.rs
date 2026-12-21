use super::*;

fn target() -> DatabaseTarget {
    DatabaseTarget {
        source: crate::types::DatabaseId::DEFAULT,
        dest: crate::types::DatabaseId::DEFAULT,
        restore_id: 1,
        restore_cut: i64::MAX,
        event_source: crate::event::EventSource::Restore,
    }
}

fn frame(surrogate: u32, ordinal: i64, text: &str) -> SyncedTextEntry {
    SyncedTextEntry {
        database_id: crate::types::DatabaseId::DEFAULT.as_u64(),
        tenant_id: 7,
        collection: "notes".to_string(),
        surrogate,
        ordinal,
        fields: if text.is_empty() {
            Vec::new()
        } else {
            vec![("body".to_string(), text.to_string())]
        },
    }
}

/// Each row keeps every frame version, in ordinal order.
#[test]
fn frames_group_by_row_in_ordinal_order() {
    let grouped = group_frames(
        7,
        target(),
        vec![frame(3, 20, ""), frame(3, 10, "alpha"), frame(4, 5, "beta")],
    )
    .expect("group");
    let notes = &grouped["notes"];
    let ordinals: Vec<i64> = notes[&3].iter().map(|(o, _)| *o).collect();
    assert_eq!(ordinals, vec![10, 20]);
    assert_eq!(notes[&4].len(), 1);
    assert!(group_frames(8, target(), vec![frame(3, 10, "x")]).is_err());
}

/// A row with a carried key binds that key. A keyless row with live text
/// is kept for a fresh surrogate. A keyless row of tombstones only
/// re-issues nothing.
#[test]
fn rows_split_by_carried_key_and_keyless_tombstones_drop() {
    let grouped = group_frames(
        7,
        target(),
        vec![
            frame(3, 10, "alpha"),
            frame(4, 5, "beta"),
            frame(4, 9, ""),
            frame(5, 7, ""),
        ],
    )
    .expect("group");
    let rows = grouped.into_values().next().expect("notes");
    let pks: HashMap<u32, &[u8]> = [(3, b"n3".as_slice())].into_iter().collect();
    let keyed = row_keys(rows, &pks);
    let keys: Vec<&RowKey> = keyed.iter().map(|(key, _)| key).collect();
    assert_eq!(
        keys,
        [&RowKey::Carried(b"n3".to_vec()), &RowKey::Keyless],
        "row 5 holds tombstones only"
    );
    assert_eq!(keyed[1].1.len(), 2, "row 4 keeps every version");
}

/// A row's unit carries one sub-record per version at its source
/// ordinal, a tombstone as `FtsDelete`, and locks the row's surrogate.
#[test]
fn a_row_unit_keeps_each_version_at_its_ordinal() {
    let name = target().bare("notes");
    let versions = vec![
        (10, vec![("body".to_string(), "alpha".to_string())]),
        (20, Vec::new()),
    ];
    let unit = row_unit(&name, Surrogate::new(9), b"n1", versions).expect("unit");
    assert_eq!(unit.ops.len(), 2);
    assert_eq!(unit.ops[0].record_type, RecordType::FtsIndex as u32);
    let index = FtsIndexPayload::from_bytes(&unit.ops[0].payload).expect("index");
    assert_eq!(index.sys_from, Some(10));
    assert_eq!(
        index.doc_id,
        StorageKey::for_surrogate(Surrogate::new(9)).to_string()
    );
    assert_eq!(unit.ops[1].record_type, RecordType::FtsDelete as u32);
    let delete = FtsDeletePayload::from_bytes(&unit.ops[1].payload).expect("delete");
    assert_eq!(delete.sys_from, Some(20));
    assert_eq!(unit.synced_text[0].surrogate, 9);
    assert_eq!(unit.identities[0].surrogate, Surrogate::new(9));
}
