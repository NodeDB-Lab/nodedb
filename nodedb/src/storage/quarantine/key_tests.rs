use super::*;

#[test]
fn same_collection_in_two_tenants_is_two_keys() {
    let a = SegmentKey::Columnar {
        scope: CollectionScope::new(1, 10, "orders"),
        segment_id: 1,
    };
    let b = SegmentKey::Columnar {
        scope: CollectionScope::new(1, 11, "orders"),
        segment_id: 1,
    };
    assert_ne!(a, b);
}

#[test]
fn display_names_every_scope_part() {
    let k = SegmentKey::Fts {
        scope: CollectionScope::new(2, 3, "docs"),
        field: Some("body".to_string()),
        segment_id: "s7".to_string(),
    };
    assert_eq!(
        k.to_string(),
        "engine=fts database_id=2 tenant_id=3 collection=docs field=body segment_id=s7"
    );
}
