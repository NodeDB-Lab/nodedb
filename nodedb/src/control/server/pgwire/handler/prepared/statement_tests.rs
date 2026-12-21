use super::*;

#[test]
fn concrete_projection_rebinds_non_star_lookup_keys_positionally() {
    let committed = vec![
        ResultColumn {
            name: "pg_encoding_to_char(NULL)".to_owned(),
            lookup_key: "pg_encoding_to_char(NULL)".to_owned(),
            ty: DdlColType::Text,
        },
        ResultColumn {
            name: "cast(null as bigint) + 1".to_owned(),
            lookup_key: "cast(null as bigint) + 1".to_owned(),
            ty: DdlColType::Int8,
        },
    ];
    let live_schema = OutputSchema {
        columns: vec![
            OutputColumn {
                display_name: "pg_encoding_to_char(6)".to_owned(),
                lookup_key: "pg_encoding_to_char(6)".to_owned(),
                ty: DdlColType::Text,
            },
            OutputColumn {
                display_name: "cast(2147483647 as bigint) + 1".to_owned(),
                lookup_key: "cast(2147483647 as bigint) + 1".to_owned(),
                ty: DdlColType::Int8,
            },
        ],
        is_star: false,
        star: Default::default(),
        cp_computed: Vec::new(),
        declared_key: None,
    };

    let projected = concrete_projection(&committed, &live_schema).expect("non-empty columns");
    assert!(!projected.is_star);
    assert_eq!(
        projected.columns[0].display_name,
        "pg_encoding_to_char(NULL)"
    );
    assert_eq!(projected.columns[0].lookup_key, "pg_encoding_to_char(6)");
    assert_eq!(
        projected.columns[1].display_name,
        "cast(null as bigint) + 1"
    );
    assert_eq!(
        projected.columns[1].lookup_key,
        "cast(2147483647 as bigint) + 1"
    );
    assert_eq!(projected.columns[1].ty, DdlColType::Int8);
}
