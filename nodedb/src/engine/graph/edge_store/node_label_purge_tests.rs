use nodedb_types::{DatabaseId, TenantId};

use super::*;

fn make_store() -> (EdgeStore, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = EdgeStore::open(&dir.path().join("graph.redb")).expect("open");
    (store, dir)
}

fn put(store: &EdgeStore, node: &str, ordinal: i64, labels: &[&str]) {
    let labels: Vec<String> = labels.iter().map(|l| l.to_string()).collect();
    store
        .put_node_label_version(
            DatabaseId::DEFAULT,
            TenantId::new(1),
            node,
            ordinal,
            None,
            &labels,
        )
        .expect("put");
}

fn labels_at(store: &EdgeStore, cut: i64) -> Vec<(String, Vec<String>)> {
    store
        .node_labels_at(DatabaseId::DEFAULT, TenantId::new(1), cut)
        .expect("read")
}

/// The version visible at the horizon stays, and every read at or above
/// the horizon answers as before.
#[test]
fn the_purge_keeps_the_label_set_visible_at_the_horizon() {
    let (store, _dir) = make_store();
    put(&store, "n", 10, &["A"]);
    put(&store, "n", 20, &["B"]);
    put(&store, "n", 40, &["C"]);
    let before: Vec<_> = [25, 40, i64::MAX].map(|cut| labels_at(&store, cut)).into();

    let removed = store
        .purge_node_label_versions_below(&|_, _| Some(25))
        .expect("purge");

    assert_eq!(removed, 1, "only the set at 10 is superseded below 25");
    let after: Vec<_> = [25, 40, i64::MAX].map(|cut| labels_at(&store, cut)).into();
    assert_eq!(before, after);
}

/// An empty label set at or below the horizon with nothing after it
/// leaves the node's history entirely. A kept tenant keeps everything.
#[test]
fn an_emptied_node_leaves_and_a_kept_tenant_stays() {
    let (store, _dir) = make_store();
    put(&store, "n", 10, &["A"]);
    put(&store, "n", 20, &[]);
    assert_eq!(
        store
            .purge_node_label_versions_below(&|_, _| None)
            .expect("purge"),
        0
    );
    assert_eq!(
        store
            .purge_node_label_versions_below(&|_, _| Some(30))
            .expect("purge"),
        2
    );
    assert!(labels_at(&store, i64::MAX).is_empty());
}
