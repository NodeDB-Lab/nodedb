use super::*;

#[test]
fn user_and_restore_marks_persist_apart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    let user = StoredGroupMark {
        group_id: 2,
        tenant_id: 1,
        hlc: 100,
        site: 0,
        collection: "docs".into(),
        restore_id: 0,
    };
    let restore = StoredGroupMark {
        hlc: 200,
        site: RESTORE_SITE_CODE,
        restore_id: 77,
        ..user.clone()
    };
    catalog
        .raise_tenant_group_marks(&[user.clone(), restore.clone()])
        .expect("raise");
    let mut loaded = catalog.load_tenant_group_marks().expect("load");
    loaded.sort_by_key(|m| m.restore_id);
    assert_eq!(loaded, vec![user, restore]);
}
