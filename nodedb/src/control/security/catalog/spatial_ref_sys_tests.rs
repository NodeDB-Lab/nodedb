use super::*;
use nodedb_crs::parse_proj_string;

fn def(code: u32) -> CrsDef {
    let srid = Srid::new(code).unwrap();
    parse_proj_string(srid, "user tm", "+proj=tmerc +lon_0=101 +ellps=GRS80").unwrap()
}

#[test]
fn define_drop_and_reload() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    {
        let catalog = SystemCatalog::open(&path).unwrap();
        assert_eq!(
            catalog.define_custom_crs(&def(910_010)).unwrap(),
            CustomCrsWrite::Written
        );
        assert_eq!(
            catalog.define_custom_crs(&def(910_010)).unwrap(),
            CustomCrsWrite::Unchanged
        );
        let srid = Srid::new(910_010).unwrap();
        assert_eq!(
            catalog.drop_custom_crs(srid).unwrap(),
            CustomCrsWrite::Written
        );
        assert_eq!(
            catalog.drop_custom_crs(srid).unwrap(),
            CustomCrsWrite::Unchanged
        );
        assert_eq!(
            catalog.define_custom_crs(&def(910_010)).unwrap(),
            CustomCrsWrite::Unchanged
        );
        catalog.define_custom_crs(&def(910_011)).unwrap();
        assert_eq!(
            catalog.define_custom_crs(&def(4326)).unwrap(),
            CustomCrsWrite::Unchanged
        );
    }
    let reopened = SystemCatalog::open(&path).unwrap();
    let set = reopened.custom_crs_set();
    assert_eq!(set.len(), 2);
    assert_eq!(
        set.get(Srid::new(910_010).unwrap()),
        Some(&CustomCrsState::Dropped)
    );
    assert!(matches!(
        set.get(Srid::new(910_011).unwrap()),
        Some(CustomCrsState::Live(_))
    ));
}
