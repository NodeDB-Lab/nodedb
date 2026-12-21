use super::type_oid_to_info_schema;

#[test]
fn info_schema_type_mapping_matches_pg_conventions() {
    assert_eq!(type_oid_to_info_schema(23), ("integer", "int4"));
    assert_eq!(type_oid_to_info_schema(20), ("bigint", "int8"));
    assert_eq!(type_oid_to_info_schema(25), ("text", "text"));
    assert_eq!(type_oid_to_info_schema(16), ("boolean", "bool"));
    assert_eq!(type_oid_to_info_schema(701), ("double precision", "float8"));
    assert_eq!(
        type_oid_to_info_schema(1043),
        ("character varying", "varchar")
    );
    assert_eq!(
        type_oid_to_info_schema(1184),
        ("timestamp with time zone", "timestamptz")
    );
}
