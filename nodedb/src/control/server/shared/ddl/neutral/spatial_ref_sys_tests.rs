use super::*;

#[test]
fn codes_outside_the_user_range_are_refused() {
    assert!(srid_of(910_000).is_ok());
    assert!(srid_of(989_999).is_ok());
    for code in [0, 4326, 909_999, 990_001, 999_999, u64::from(u32::MAX) + 1] {
        let err = srid_of(code).unwrap_err();
        assert_eq!(err.sqlstate, INVALID_PARAMETER, "{code}");
    }
}

#[test]
fn definitions_parse_in_each_format() {
    let srid = Srid::new(910_100).unwrap();
    let def =
        parse_definition(srid, "n", CrsTextFormat::Proj, "+proj=longlat +datum=WGS84").unwrap();
    let wkt = def.to_wkt2();
    let json = def.to_projjson();
    assert_eq!(
        parse_definition(srid, "n", CrsTextFormat::Wkt2, &wkt).unwrap(),
        def
    );
    assert_eq!(
        parse_definition(srid, "n", CrsTextFormat::ProjJson, &json).unwrap(),
        def
    );
    let err = parse_definition(srid, "n", CrsTextFormat::Proj, "+proj=bonne").unwrap_err();
    assert_eq!(err.sqlstate, INVALID_PARAMETER);
}

#[test]
fn a_refused_drop_names_every_dependent() {
    let srid = Srid::new(910_100).unwrap();
    let message = dependents_message(
        srid,
        &[
            "array 'scene' (tenant 1, database 0): GEOREF".to_string(),
            "collection 'parcels' (tenant 1, database 0): CHECK constraint 'z'".to_string(),
        ],
    );
    assert!(
        message.starts_with("cannot drop SRID 910100: 2 catalog"),
        "{message}"
    );
    assert!(message.contains("array 'scene'"), "{message}");
    assert!(message.contains("CHECK constraint 'z'"), "{message}");
}

#[test]
fn refused_changes_map_to_their_sqlstate() {
    let srid = Srid::new(910_100).unwrap();
    assert_eq!(
        set_error(CustomCrsError::WasDropped { srid }).sqlstate,
        DUPLICATE_OBJECT
    );
    assert_eq!(
        set_error(CustomCrsError::NotFound { srid }).sqlstate,
        UNDEFINED_OBJECT
    );
}
