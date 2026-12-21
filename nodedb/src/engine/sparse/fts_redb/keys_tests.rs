use super::*;

#[test]
fn document_and_field_keys_differ_only_in_the_field_component() {
    let doc = IndexScope::document("c");
    let title = IndexScope::field("c", "title").unwrap();
    let s = Surrogate::new(7);
    assert_eq!(posting_key(1, 2, doc, "t", s), (1, 2, "c", "", "t", 7));
    assert_eq!(
        posting_key(1, 2, title, "t", s),
        (1, 2, "c", "title", "t", 7)
    );
    assert_eq!(meta_key(1, 2, title, "m"), (1, 2, "c", "title", "m"));
    assert_eq!(stats_key(1, 2, title), (1, 2, "c", "title"));
    assert_eq!(doc_key(1, 2, doc, Surrogate::new(7)), (1, 2, "c", "", 7));
}

#[test]
fn owners_cover_exactly_their_keys() {
    let title = IndexScope::field("c", "title").unwrap();
    let index = KeyOwner::index(1, 2, title);
    assert!(index.owns(1, 2, "c", Some("title")));
    assert!(!index.owns(1, 2, "c", Some("")));
    assert!(!index.owns(1, 2, "c", Some("title2")));
    assert!(!index.owns(1, 2, "cc", Some("title")));

    let coll = KeyOwner::collection(1, 2, "c");
    assert!(coll.owns(1, 2, "c", Some("")));
    assert!(coll.owns(1, 2, "c", Some("\u{10ffff}field")));
    assert!(coll.owns(1, 2, "c", None));
    assert!(!coll.owns(1, 2, "c\0", Some("")));
    assert!(!coll.owns(1, 3, "c", Some("")));

    let tenant = KeyOwner::tenant(1, 2);
    assert!(tenant.owns(1, 2, "anything", Some("x")));
    assert!(!tenant.owns(2, 2, "anything", Some("x")));
}

#[test]
fn owner_lower_bounds_sort_before_every_owned_key() {
    let coll = KeyOwner::collection(1, 2, "c");
    assert!(coll.posting_start() <= (1, 2, "c", "", "", 0));
    assert!(coll.str_start() <= (1, 2, "c", "", ""));
    assert!(coll.doc_start() <= (1, 2, "c", "", 0));
    assert!(coll.stats_start() <= (1, 2, "c", ""));
    assert!(coll.doc_fields_start() <= (1, 2, "c", 0));
    let tenant = KeyOwner::tenant(1, 2);
    assert!(tenant.str_start() <= (1, 2, "", "", ""));
}
