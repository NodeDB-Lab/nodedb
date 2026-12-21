use super::*;

#[test]
fn scalars_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    {
        let catalog = SystemCatalog::open(&path).unwrap();
        assert_eq!(catalog.load_cluster_version().unwrap(), None);
        catalog.put_cluster_version(4).unwrap();
        catalog.put_ddl_owner(Some((77, 3))).unwrap();
    }
    let catalog = SystemCatalog::open(&path).unwrap();
    assert_eq!(catalog.load_cluster_version().unwrap(), Some(4));
    assert_eq!(catalog.load_ddl_owner().unwrap(), Some((77, 3)));
    catalog.put_ddl_owner(None).unwrap();
    assert_eq!(catalog.load_ddl_owner().unwrap(), None);
}
