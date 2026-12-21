use super::*;

#[test]
fn every_note_row_round_trips() {
    let scope = NoteScope {
        db: 0,
        tenant: 1,
        collection: "orders".into(),
        vshard: 3,
        lsn: 90,
    };
    for key in [
        None,
        Some(KeyRepr::Surrogate(7)),
        Some(KeyRepr::KvKey(Box::from(&b"k"[..]))),
        Some(KeyRepr::Edge {
            src: "a".into(),
            label: "l".into(),
            dst: "b".into(),
            edge_id: "".into(),
        }),
    ] {
        let row = NoteRow {
            scope: scope.clone(),
            key,
        };
        assert!(row.spill_weight() > 0);
        let bytes = zerompk::to_msgpack_vec(&row).expect("encode");
        let back: NoteRow = zerompk::from_msgpack(&bytes).expect("decode");
        assert_eq!(back, row);
    }
}
