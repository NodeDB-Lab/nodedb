use super::*;
use nodedb_types::Value;

#[test]
fn both_splits_only_when_oriented() {
    assert_eq!(
        hop_passes(Direction::Both, true),
        HopPasses::Oriented(&[Orientation::Out, Orientation::In])
    );
    assert_eq!(hop_passes(Direction::Both, false), HopPasses::Unoriented);
    assert_eq!(
        hop_passes(Direction::In, true),
        HopPasses::Oriented(&[Orientation::In])
    );
    assert_eq!(
        hop_passes(Direction::Out, false),
        HopPasses::Oriented(&[Orientation::Out])
    );
}

#[test]
fn an_incoming_row_flips_to_its_physical_orientation() {
    assert_eq!(Orientation::In.endpoints("b", "a"), ("a", "b"));
    assert_eq!(Orientation::Out.endpoints("a", "b"), ("a", "b"));
}

#[test]
fn property_image_keeps_an_object_and_refuses_anything_else() {
    fn image(bytes: &[u8]) -> crate::Result<Vec<u8>> {
        property_image(Cow::Borrowed(bytes), "a", "L", "b")
    }
    assert!(image(&[]).expect("empty is {}").is_empty());
    let native = nodedb_graph::encode_edge_properties(std::collections::HashMap::from([(
        "w".to_string(),
        Value::Decimal("12.50".parse().expect("decimal")),
    )]))
    .expect("encode");
    assert_eq!(image(&native).expect("a native object"), native);
    let plain =
        nodedb_types::json_msgpack::json_to_msgpack(&serde_json::json!({"w": 2})).expect("encode");
    assert_eq!(image(&plain).expect("a plain map"), plain);
    let list =
        nodedb_types::json_msgpack::json_to_msgpack(&serde_json::json!([1])).expect("encode");
    assert!(image(&list).is_err());
}

/// The stored image of `fields`, as an edge write stores it.
fn stored(fields: Vec<(&str, Value)>) -> Vec<u8> {
    nodedb_graph::encode_edge_properties(
        fields
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect(),
    )
    .expect("encode properties")
}

/// The property object a returned image decodes to.
fn object(image: &[u8]) -> std::collections::HashMap<String, Value> {
    nodedb_graph::decode_edge_properties(image).expect("decode properties")
}

fn store() -> (EdgeStore, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = EdgeStore::open(&dir.path().join("graph.redb")).expect("open edge store");
    (store, dir)
}

fn scope<'a>(
    collection: Option<&'a str>,
    filters: &'a [MetadataFilter],
    with_properties: bool,
) -> HopPropertyScope<'a> {
    HopPropertyScope {
        database: DatabaseId::DEFAULT,
        tenant: TenantId::new(1),
        collection,
        filters,
        with_properties,
        read_scope: GraphReadScope::default(),
    }
}

#[test]
fn nothing_to_do_opens_nothing_and_a_predicate_needs_a_collection() {
    let (store, _dir) = store();
    assert!(
        HopEdgeProperties::open(&store, scope(None, &[], false))
            .unwrap()
            .is_none()
    );
    let filters = [MetadataFilter::eq("k", 1i64)];
    assert!(matches!(
        HopEdgeProperties::open(&store, scope(None, &filters, false)),
        Err(crate::Error::BadRequest { .. })
    ));
    assert!(matches!(
        HopEdgeProperties::open(&store, scope(None, &[], true)),
        Err(crate::Error::BadRequest { .. })
    ));
}

#[test]
fn cross_filters_on_stored_properties_and_returns_them() {
    let (store, _dir) = store();
    let props = stored(vec![
        ("score", Value::Integer(9)),
        ("price", Value::Decimal("12.50".parse().expect("decimal"))),
    ]);
    let edge = EdgeRef::new(DatabaseId::DEFAULT, TenantId::new(1), "g", "a", "L", "b");
    store
        .put_edge_versioned(edge, &props, 10, 10, i64::MAX)
        .expect("put edge");
    let filters = [MetadataFilter::Gt {
        field: "score".into(),
        value: Value::Integer(5),
    }];
    let mut hop = HopEdgeProperties::open(&store, scope(Some("g"), &filters, true))
        .unwrap()
        .expect("a predicate opens a reader");
    match hop.cross("a", "L", "b", "", None).unwrap() {
        EdgeCrossing::Admitted(Some(image)) => {
            let fields = object(&image);
            assert_eq!(fields.get("score"), Some(&Value::Integer(9)));
            assert_eq!(
                fields.get("price"),
                Some(&Value::Decimal("12.50".parse().expect("decimal")))
            );
        }
        _ => panic!("score 9 > 5 admits the edge with its properties"),
    }
    // An edge with no live version evaluates as `{}`: `score > 5` fails.
    assert!(matches!(
        hop.cross("a", "L", "zz", "", None).unwrap(),
        EdgeCrossing::Rejected
    ));
}

/// A staged map replaces the stored one for the predicate and the result.
#[test]
fn staged_properties_replace_the_stored_map() {
    let (store, _dir) = store();
    let stored_map = stored(vec![("score", Value::Integer(9))]);
    let edge = EdgeRef::new(DatabaseId::DEFAULT, TenantId::new(1), "g", "a", "L", "b");
    store
        .put_edge_versioned(edge, &stored_map, 10, 10, i64::MAX)
        .expect("put edge");
    let staged = stored(vec![("score", Value::Integer(1))]);
    let filters = [MetadataFilter::Gt {
        field: "score".into(),
        value: Value::Integer(5),
    }];
    let mut hop = HopEdgeProperties::open(&store, scope(Some("g"), &filters, true))
        .unwrap()
        .expect("a predicate opens a reader");
    assert!(matches!(
        hop.cross("a", "L", "b", "", Some(&staged)).unwrap(),
        EdgeCrossing::Rejected
    ));
    assert!(
        hop.reader.is_none(),
        "a staged map reads nothing from the store"
    );
    let fresh = stored(vec![("score", Value::Integer(7))]);
    match hop.cross("a", "L", "new", "", Some(&fresh)).unwrap() {
        EdgeCrossing::Admitted(Some(image)) => {
            assert_eq!(object(&image).get("score"), Some(&Value::Integer(7)));
        }
        _ => panic!("a staged edge with score 7 is admitted with its staged map"),
    }
}

/// A predicate-only hop refuses an edge whose properties do not decode,
/// as a hop that returns properties does.
#[test]
fn undecodable_properties_fail_a_predicate_only_hop() {
    let (store, _dir) = store();
    let mut corrupt = nodedb_types::json_msgpack::json_to_msgpack(&serde_json::json!({"score": 9}))
        .expect("encode");
    let last = corrupt.len() - 1;
    corrupt[last] = 0xc1;
    let filters = [MetadataFilter::Gt {
        field: "score".into(),
        value: Value::Integer(5),
    }];
    for with_properties in [false, true] {
        let mut hop = HopEdgeProperties::open(&store, scope(Some("g"), &filters, with_properties))
            .unwrap()
            .expect("a predicate opens a reader");
        assert!(matches!(
            hop.cross("a", "L", "b", "", Some(&corrupt)),
            Err(crate::Error::Codec { .. })
        ));
    }
}
