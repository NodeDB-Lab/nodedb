use super::*;

fn state(vshard_id: u32, w: u64, tail: &[(u64, u32)]) -> StoredCalvinApplied {
    StoredCalvinApplied {
        mirror_database: None,
        vshard_id,
        fully_applied_epoch: w,
        tail: tail.iter().copied().collect(),
    }
}

/// A mirror's row and the local row of one vShard stay apart, and dropping
/// the mirror removes only its rows.
#[test]
fn a_mirror_row_stays_apart_and_drops_with_its_database() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    let local = state(3, NONE_FULLY_APPLIED, &[(2, 1)]);
    let mirror = StoredCalvinApplied {
        mirror_database: Some(1024),
        ..state(3, NONE_FULLY_APPLIED, &[(9, 9)])
    };
    catalog
        .save_calvin_applied(vec![local.clone(), mirror.clone()])
        .expect("save");
    assert_eq!(
        catalog.load_all_calvin_applied().expect("load"),
        vec![local.clone(), mirror]
    );
    catalog.delete_mirror_calvin_applied(1024).expect("delete");
    assert_eq!(
        catalog.load_all_calvin_applied().expect("load"),
        vec![local]
    );
}

#[test]
fn saved_state_reloads_and_only_grows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    assert!(catalog.load_all_calvin_applied().expect("load").is_empty());

    catalog
        .save_calvin_applied(vec![state(3, NONE_FULLY_APPLIED, &[(0, 0), (2, 1)])])
        .expect("save");
    catalog
        .save_calvin_applied(vec![state(3, 1, &[(4, 0)])])
        .expect("save");
    assert_eq!(
        catalog.load_all_calvin_applied().expect("load"),
        vec![state(3, 1, &[(2, 1), (4, 0)])]
    );
}
