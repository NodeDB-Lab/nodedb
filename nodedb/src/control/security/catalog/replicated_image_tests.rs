use super::*;
use crate::control::security::catalog::StoredCollection;
use nodedb_types::DatabaseId;

/// Every replicated table is a bootstrap table, and no label repeats.
#[test]
fn replicated_tables_are_bootstrap_tables() {
    let bootstrap: Vec<&str> = super::super::bootstrap_tables::BOOTSTRAP_TABLES
        .iter()
        .map(|table| table.label)
        .collect();
    let labels = replicated_table_labels();
    for label in &labels {
        assert!(
            bootstrap.contains(label),
            "{label} is not a bootstrap table"
        );
    }
    let mut sorted = labels.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted.len(), labels.len(), "a replicated label repeats");
}

/// A node that installs a group 0 snapshot resumes the mirror's cut state.
#[test]
fn the_image_carries_the_mirror_cut_state() {
    let source = SystemCatalog::open_in_memory().unwrap();
    let target = SystemCatalog::open_in_memory().unwrap();
    let db = DatabaseId::new(1050);
    let state = nodedb_types::MirrorCutState {
        ready_cut: 3,
        applied_cut: 2,
        applied_cut_hlc_ns: 9,
        cap_ordinal: 9,
        positions: Vec::new(),
        epochs: Vec::new(),
        fence_epoch: 0,
        source_timeline: None,
    };
    source.raise_mirror_cut_state(db, &state).unwrap();

    let image = source.begin_replicated_read().unwrap().dump().unwrap();
    target.replace_replicated_tables(&image).unwrap();

    assert_eq!(target.get_mirror_cut_state(db).unwrap(), Some(state));
}

/// A dump replaces another catalog's tables exactly: rows it lacks are
/// removed, rows it holds are written.
#[test]
fn dump_then_replace_copies_the_replicated_tables() {
    let source = SystemCatalog::open_in_memory().unwrap();
    let target = SystemCatalog::open_in_memory().unwrap();
    source
        .put_collection(
            DatabaseId::DEFAULT,
            &StoredCollection::stamped_for_test(1, "kept", "admin"),
        )
        .unwrap();
    target
        .put_collection(
            DatabaseId::DEFAULT,
            &StoredCollection::stamped_for_test(1, "stale", "admin"),
        )
        .unwrap();

    let image = source.begin_replicated_read().unwrap().dump().unwrap();
    target.replace_replicated_tables(&image).unwrap();

    assert!(
        target
            .get_collection(DatabaseId::DEFAULT, 1, "kept")
            .unwrap()
            .is_some()
    );
    assert!(
        target
            .get_collection(DatabaseId::DEFAULT, 1, "stale")
            .unwrap()
            .is_none()
    );
    assert_eq!(
        target.begin_replicated_read().unwrap().dump().unwrap(),
        image
    );
}

/// A counter this node advanced past the image keeps its local value,
/// and one the image advanced further takes the image's.
#[test]
fn replace_never_moves_a_local_counter_down() {
    let source = SystemCatalog::open_in_memory().unwrap();
    let target = SystemCatalog::open_in_memory().unwrap();
    source.put_surrogate_hwm(10).unwrap();
    source.save_next_user_id(40).unwrap();
    target.put_surrogate_hwm(25).unwrap();
    target.save_next_user_id(7).unwrap();

    let image = source.begin_replicated_read().unwrap().dump().unwrap();
    target.replace_replicated_tables(&image).unwrap();

    assert_eq!(target.get_surrogate_hwm().unwrap(), 25);
    assert_eq!(target.load_next_user_id().unwrap(), 40);
}

/// An image with a missing table is refused before any write.
#[test]
fn an_incomplete_image_is_refused() {
    let catalog = SystemCatalog::open_in_memory().unwrap();
    let mut image = catalog.begin_replicated_read().unwrap().dump().unwrap();
    image.pop();
    assert!(catalog.replace_replicated_tables(&image).is_err());
}
