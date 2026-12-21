use super::*;

fn key(host: &str) -> SeriesKey {
    SeriesKey::new("cpu", vec![("host".into(), host.into())])
}

/// A catalog that agrees merges. One that gives an id or a key another
/// meaning conflicts.
#[test]
fn a_conflicting_registration_is_named() {
    let mut held = SeriesCatalog::new();
    let a = held.resolve(&key("a"));
    let mut restored = SeriesCatalog::new();
    assert!(restored.install(a, key("a"), 0));
    let b = restored.resolve(&key("b"));
    assert_eq!(catalog_conflict(&held, &restored), None);

    let mut clash = SeriesCatalog::new();
    assert!(clash.install(a, key("z"), 0));
    assert!(catalog_conflict(&held, &clash).is_some());

    let mut moved = SeriesCatalog::new();
    assert!(moved.install(b, key("a"), 3));
    assert!(catalog_conflict(&held, &moved).is_some());
}
