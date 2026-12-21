use super::*;

#[test]
fn a_mark_only_rises() {
    let marks = TenantMarks::default();
    marks.raise(1, 7, 100, MarkSite::ReplicatedApply, Some("docs"));
    marks.raise(1, 7, 50, MarkSite::ReplicatedApply, None);
    let mark = marks.get(1, 7).expect("mark");
    assert_eq!(mark.hlc, 100);
    assert_eq!(mark.collection.as_deref(), Some("docs"));
    assert!(marks.get(2, 7).is_none(), "a mark binds only its group");
}

/// A restore write keeps its own mark: it never hides an older user write
/// newer than a backup, and the user mark never carries a restore id.
#[test]
fn a_restore_write_never_hides_a_user_write() {
    let marks = TenantMarks::default();
    marks.raise(1, 7, 100, MarkSite::ReplicatedApply, Some("docs"));
    marks.raise_restore(1, 7, 300, Some("docs"), 42);
    assert_eq!(marks.get(1, 7).map(|m| m.hlc), Some(100));
    let all = marks.get_all(1, 7);
    assert_eq!(all.len(), 2);
    assert_eq!(all[1].restore_id, 42);
    assert_eq!(all[1].site, MarkSite::Restore);

    marks.raise_restore(1, 7, 400, None, 0);
    assert_eq!(
        marks.get(1, 7).map(|m| m.hlc),
        Some(400),
        "a re-issue with no restore id raises the user mark"
    );
}

#[test]
fn group_entries_carry_restore_marks_across_a_snapshot() {
    let source = TenantMarks::default();
    source.raise(4, 7, 100, MarkSite::ReplicatedApply, None);
    source.raise_restore(4, 7, 200, Some("c"), 9);
    let entries = source.group_entries(4);
    assert_eq!(entries.len(), 2);

    let follower = TenantMarks::default();
    follower.raise_group_entries(4, &entries);
    assert_eq!(follower.get_all(4, 7), source.get_all(4, 7));
}

#[test]
fn persisted_marks_survive_a_reload() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    let marks = TenantMarks::default();
    marks.raise(3, 1, 900, MarkSite::ReplicatedApply, Some("orders"));
    marks.raise_restore(4, 1, 950, Some("orders"), 5);
    marks.persist(&catalog).expect("persist");

    let reloaded = TenantMarks::load(&catalog).expect("reload");
    assert_eq!(
        reloaded.get(3, 1),
        Some(GroupMark {
            hlc: 900,
            site: MarkSite::ReplicatedApply,
            collection: Some("orders".to_owned()),
            restore_id: 0,
        })
    );
    assert_eq!(
        reloaded.get_all(4, 1),
        vec![GroupMark {
            hlc: 950,
            site: MarkSite::Restore,
            collection: Some("orders".to_owned()),
            restore_id: 5,
        }]
    );
}
