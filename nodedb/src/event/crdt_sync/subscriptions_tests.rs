use super::*;

fn eq_predicate(field: &str, value: &str) -> Vec<u8> {
    zerompk::to_msgpack_vec(&MetadataFilter::Eq {
        field: field.into(),
        value: nodedb_types::Value::String(value.into()),
    })
    .expect("encode predicate")
}

fn shape(collection: &str) -> SubscribedShape {
    SubscribedShape::new(collection.into(), Vec::new()).expect("empty predicate decodes")
}

#[test]
fn empty_state_subscribes_and_holds_nothing() {
    let subs = SessionSubscriptions::default();
    assert!(!subs.subscribes("orders"));
    assert!(!subs.holds("orders"));
    assert_eq!(subs.subscribed_collections().count(), 0);
    assert_eq!(subs.shapes_on("orders").count(), 0);
}

#[test]
fn shape_subscribes_its_collection_only() {
    let mut subs = SessionSubscriptions::default();
    let (replaced, change) = subs.insert_shape("sh1".into(), shape("orders"));
    assert!(replaced.is_none());
    assert_eq!(change.gained.as_deref(), Some("orders"));
    assert!(change.lost.is_none());

    assert!(subs.subscribes("orders"));
    assert!(subs.holds("orders"));
    assert!(!subs.subscribes("users"));
    assert_eq!(subs.shapes_on("orders").count(), 1);
    assert_eq!(subs.shapes_on("users").count(), 0);
}

#[test]
fn replacing_a_shape_moves_its_collection() {
    let mut subs = SessionSubscriptions::default();
    subs.insert_shape("sh1".into(), shape("orders"));
    let (replaced, change) = subs.insert_shape("sh1".into(), shape("users"));

    assert_eq!(replaced.map(|s| s.collection), Some("orders".to_string()));
    assert_eq!(change.gained.as_deref(), Some("users"));
    assert_eq!(change.lost.as_deref(), Some("orders"));
    assert!(!subs.subscribes("orders"));
    assert!(subs.subscribes("users"));
    assert_eq!(subs.shape_count(), 1);
}

#[test]
fn replacing_on_the_same_collection_moves_nothing() {
    let mut subs = SessionSubscriptions::default();
    subs.insert_shape("sh1".into(), shape("orders"));
    let (replaced, change) = subs.insert_shape("sh1".into(), shape("orders"));

    assert!(replaced.is_some());
    assert_eq!(change, CollectionChange::default());
    assert!(subs.subscribes("orders"));
}

#[test]
fn removing_the_last_shape_releases_the_collection() {
    let mut subs = SessionSubscriptions::default();
    subs.insert_shape("sh1".into(), shape("orders"));
    subs.insert_shape("sh2".into(), shape("orders"));

    let (removed, change) = subs.remove_shape("sh1");
    assert!(removed.is_some());
    assert_eq!(change, CollectionChange::default());
    assert!(subs.subscribes("orders"));

    let (removed, change) = subs.remove_shape("sh2");
    assert!(removed.is_some());
    assert_eq!(change.lost.as_deref(), Some("orders"));
    assert!(!subs.subscribes("orders"));
    assert!(subs.remove_shape("sh2").0.is_none());
}

#[test]
fn held_collection_is_held_but_not_subscribed() {
    let mut subs = SessionSubscriptions::default();
    assert!(subs.hold("orders"));
    assert!(!subs.hold("orders"));

    assert!(subs.holds("orders"));
    assert!(!subs.subscribes("orders"));
    assert_eq!(subs.subscribed_collections().count(), 0);
}

#[test]
fn predicate_decodes_once_and_is_shared() {
    let bytes = eq_predicate("status", "open");
    let shape = SubscribedShape::new("orders".into(), bytes.clone()).expect("predicate decodes");
    let copy = shape.clone();

    assert_eq!(shape.predicate_bytes(), bytes.as_slice());
    let (Some(a), Some(b)) = (shape.predicate(), copy.predicate()) else {
        panic!("predicate decoded");
    };
    assert!(Arc::ptr_eq(a, b));
}

#[test]
fn undecodable_predicate_is_never_held() {
    assert!(SubscribedShape::new("orders".into(), vec![0xc1, 0xff]).is_none());
}
