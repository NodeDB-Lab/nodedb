use super::*;

#[test]
fn several_writes_to_one_row_collapse_to_their_net_kind() {
    // Insert then update: absent before, holds a value after.
    assert_eq!(RedoRowKind::net(false, true), RedoRowKind::Insert);
    // Update of a committed row.
    assert_eq!(RedoRowKind::net(true, true), RedoRowKind::Update);
    // Update then delete: present before, deleted after.
    assert_eq!(RedoRowKind::net(true, false), RedoRowKind::Delete);
    // Insert then delete: absent before and after.
    assert_eq!(RedoRowKind::net(false, false), RedoRowKind::NoChange);
}

#[test]
fn a_change_round_trips() {
    let change = RedoRowChange {
        collection: "orders".into(),
        row: "o1".into(),
        kind: RedoRowKind::Update,
    };
    let bytes = zerompk::to_msgpack_vec(&change).expect("encode");
    let decoded: RedoRowChange = zerompk::from_msgpack(&bytes).expect("decode");
    assert_eq!(decoded, change);
}
