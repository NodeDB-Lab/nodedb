use super::*;

#[test]
fn enrollment_preauthorization_survives_reopen_and_revoke() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    let spki = [0x71; 32];
    {
        let cat = SystemCatalog::open(&path).unwrap();
        cat.put_enrollment_preauthorization(&spki, 50_000).unwrap();
    }
    {
        let cat = SystemCatalog::open(&path).unwrap();
        assert_eq!(
            cat.list_enrollment_preauthorizations(10_000).unwrap(),
            vec![(spki, 50_000)]
        );
        cat.remove_enrollment_preauthorization(&spki).unwrap();
    }
    let cat = SystemCatalog::open(&path).unwrap();
    assert!(
        cat.list_enrollment_preauthorizations(10_000)
            .unwrap()
            .is_empty()
    );
}
