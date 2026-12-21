use super::*;

/// Keyed rows come first in order. A grouped collection publishes one
/// `*` entry per kind, in insert, update, delete order. No change
/// publishes nothing.
#[test]
fn entries_follow_the_live_shapes() {
    let mut changes = RestoreChanges::default();
    changes.note_grouped("metrics", RedoRowKind::Delete);
    changes.note_grouped("metrics", RedoRowKind::Insert);
    changes.note_grouped("metrics", RedoRowKind::Insert);
    changes.note_grouped("metrics", RedoRowKind::NoChange);
    changes.note_row("docs", "s1".into(), RedoRowKind::Update);
    changes.note_row("docs", "s2".into(), RedoRowKind::NoChange);
    let entries: Vec<(String, String, RedoRowKind)> = changes
        .into_changes()
        .into_iter()
        .map(|c| (c.collection, c.row, c.kind))
        .collect();
    assert_eq!(
        entries,
        vec![
            ("docs".into(), "s1".into(), RedoRowKind::Update),
            ("metrics".into(), EVERY_ROW.into(), RedoRowKind::Insert),
            ("metrics".into(), EVERY_ROW.into(), RedoRowKind::Delete),
        ]
    );
}
