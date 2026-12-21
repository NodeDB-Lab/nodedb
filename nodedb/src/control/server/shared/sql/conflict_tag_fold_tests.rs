use super::*;

#[test]
fn every_row_updated_reports_update() {
    let mut fold = ConflictTagFold::default();
    fold.note(StagedTagKind::KvUpsert { updated: true });
    fold.note(StagedTagKind::KvUpsert { updated: true });
    assert_eq!(
        fold.fold(StagedTagKind::KvUpsert { updated: false }),
        StagedTagKind::KvUpsert { updated: true }
    );
}

#[test]
fn one_inserted_row_reports_insert() {
    let mut fold = ConflictTagFold::default();
    fold.note(StagedTagKind::KvUpsert { updated: true });
    fold.note(StagedTagKind::KvUpsert { updated: false });
    assert_eq!(
        fold.fold(StagedTagKind::KvUpsert { updated: true }),
        StagedTagKind::KvUpsert { updated: false }
    );
}

#[test]
fn other_tags_pass_through() {
    let mut fold = ConflictTagFold::default();
    fold.note(StagedTagKind::Insert);
    assert_eq!(fold.fold(StagedTagKind::Merge), StagedTagKind::Merge);
}
