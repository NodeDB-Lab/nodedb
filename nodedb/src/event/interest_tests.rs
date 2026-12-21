use super::*;

const DB: DatabaseId = DatabaseId::DEFAULT;

fn slice_with(database_id: DatabaseId, collection: &str) -> Arc<InterestSlice> {
    let slice = InterestSlice::new();
    let mut interest = Interest::default();
    interest.insert(database_id, collection);
    slice.publish(interest);
    slice
}

#[test]
fn an_uninstalled_set_consumes_nothing() {
    assert!(!EventInterest::new().consumes(DB, "metrics"));
}

#[test]
fn a_named_collection_is_consumed_in_its_database_only() {
    let interest = EventInterest::new();
    interest.install(InterestSources {
        triggers: slice_with(DB, "metrics"),
        ..InterestSources::default()
    });
    assert!(interest.consumes(DB, "metrics"));
    assert!(!interest.consumes(DB, "other"));
    assert!(!interest.consumes(DatabaseId::new(7), "metrics"));
}

/// Outside the default database a core asks with the qualified name, as
/// its plan carries it, and the registry holds the bare catalog name.
#[test]
fn a_qualified_name_matches_its_bare_registration() {
    let db = DatabaseId::new(7);
    let interest = EventInterest::new();
    interest.install(InterestSources {
        triggers: slice_with(db, "metrics"),
        ..InterestSources::default()
    });
    assert!(interest.consumes(db, "7/metrics"));
    assert!(!interest.consumes(db, "metrics"));
    assert!(!interest.consumes(db, "8/metrics"));
}

#[test]
fn a_wildcard_consumes_every_collection_of_its_database() {
    let interest = EventInterest::new();
    interest.install(InterestSources {
        change_streams: slice_with(DB, EVERY_COLLECTION),
        ..InterestSources::default()
    });
    assert!(interest.consumes(DB, "metrics"));
    assert!(!interest.consumes(DatabaseId::new(7), "metrics"));
}

#[test]
fn a_republished_slice_replaces_the_previous_set() {
    let interest = EventInterest::new();
    let audit = slice_with(DB, "metrics");
    interest.install(InterestSources {
        dml_audit: Arc::clone(&audit),
        ..InterestSources::default()
    });
    assert!(interest.consumes(DB, "metrics"));
    audit.publish(Interest::default());
    assert!(!interest.consumes(DB, "metrics"));
}
