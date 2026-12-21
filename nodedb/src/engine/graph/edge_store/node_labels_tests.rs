use super::*;

const DB: DatabaseId = DatabaseId::DEFAULT;
const T: TenantId = TenantId::new(1);

fn make_store() -> (EdgeStore, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = EdgeStore::open(&dir.path().join("graph.redb")).expect("open store");
    (store, dir)
}

fn labels(names: &[&str]) -> Vec<String> {
    names.iter().map(|n| n.to_string()).collect()
}

#[test]
fn a_cut_reads_each_nodes_newest_label_set_at_or_below_it() {
    let (store, _dir) = make_store();
    store
        .put_node_label_version(DB, T, "a", 100, None, &labels(&["Person"]))
        .expect("put");
    store
        .put_node_label_version(DB, T, "a", 300, None, &[])
        .expect("put");
    store
        .put_node_label_version(DB, T, "b", 200, None, &labels(&["City"]))
        .expect("put");
    assert_eq!(
        store.node_labels_at(DB, T, 150).expect("read"),
        vec![("a".to_string(), labels(&["Person"]))]
    );
    assert_eq!(
        store.node_labels_at(DB, T, 250).expect("read"),
        vec![
            ("a".to_string(), labels(&["Person"])),
            ("b".to_string(), labels(&["City"]))
        ]
    );
    assert_eq!(
        store.node_labels_at(DB, T, 350).expect("read"),
        vec![("b".to_string(), labels(&["City"]))]
    );
    assert!(
        store
            .node_labels_at(DB, TenantId::new(2), i64::MAX)
            .expect("read")
            .is_empty()
    );
}

#[test]
fn a_removed_version_leaves_the_older_one() {
    let (store, _dir) = make_store();
    store
        .put_node_label_version(DB, T, "a", 100, None, &labels(&["Person"]))
        .expect("put");
    store
        .put_node_label_version(DB, T, "a", 200, None, &labels(&["Person", "Admin"]))
        .expect("put");
    store
        .remove_node_label_version(DB, T, "a", 200)
        .expect("remove");
    assert_eq!(
        store.node_labels_at(DB, T, i64::MAX).expect("read"),
        vec![("a".to_string(), labels(&["Person"]))]
    );
}

#[test]
fn a_reopened_store_skips_records_it_already_versioned() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("graph.redb");
    {
        let store = EdgeStore::open(&path).expect("open");
        assert!(store.label_version_due(Some(5)));
        store
            .put_node_label_version(DB, T, "a", 100, Some(5), &labels(&["Person"]))
            .expect("put");
    }
    let store = EdgeStore::open(&path).expect("reopen");
    assert!(!store.label_version_due(Some(5)));
    assert!(!store.label_version_due(Some(4)));
    assert!(store.label_version_due(Some(6)));
    assert!(store.label_version_due(None));
}

#[test]
fn a_record_writes_all_its_versions_with_its_mark_in_one_commit() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("graph.redb");
    let version = |node: &str, ordinal: i64, names: &[&str]| NodeLabelVersion {
        db: DB,
        tid: T,
        node: node.to_string(),
        ordinal,
        labels: labels(names),
    };
    {
        let store = EdgeStore::open(&path).expect("open");
        let replaced = store
            .put_node_label_versions(
                &[
                    version("a", 100, &["Person"][..]),
                    version("b", 100, &["City"][..]),
                    version("a", 100, &["Person", "Admin"][..]),
                ],
                Some(9),
            )
            .expect("put");
        assert_eq!(
            replaced,
            vec![None, None, Some(labels(&["Person"]))],
            "a later version of one key reports the earlier one"
        );
    }
    let store = EdgeStore::open(&path).expect("reopen");
    assert!(!store.label_version_due(Some(9)));
    assert_eq!(
        store.node_labels_at(DB, T, i64::MAX).expect("read"),
        vec![
            ("a".to_string(), labels(&["Person", "Admin"])),
            ("b".to_string(), labels(&["City"]))
        ]
    );
}

#[test]
fn the_newest_version_above_an_ordinal_names_the_current_set() {
    let (store, _dir) = make_store();
    store
        .put_node_label_version(DB, T, "a", 100, None, &labels(&["Person"]))
        .expect("put");
    store
        .put_node_label_version(DB, T, "a", 300, None, &labels(&["Admin"]))
        .expect("put");
    store
        .put_node_label_version(DB, T, "a\x00b", 900, None, &labels(&["Other"]))
        .expect("put");
    assert_eq!(
        store.newest_node_label_ordinal(DB, T, "a").expect("read"),
        Some(300)
    );
    assert_eq!(
        store.node_labels_above(DB, T, "a", 200).expect("read"),
        Some(labels(&["Admin"]))
    );
    assert_eq!(
        store.node_labels_above(DB, T, "a", 300).expect("read"),
        None
    );
    assert_eq!(
        store.newest_node_label_ordinal(DB, T, "z").expect("read"),
        None
    );
}
