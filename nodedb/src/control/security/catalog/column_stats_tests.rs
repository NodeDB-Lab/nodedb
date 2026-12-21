use super::*;
use crate::control::security::catalog::types::SystemCatalog;

fn make_catalog() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().unwrap();
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    (dir, catalog)
}

fn sample(database_id: u64, column: &str) -> StoredColumnStats {
    StoredColumnStats {
        database_id,
        tenant_id: 1,
        collection: "users".into(),
        column: column.into(),
        row_count: 10000,
        null_count: 50,
        distinct_count: 9500,
        min_value: Some("a@b.com".into()),
        max_value: Some("z@z.org".into()),
        avg_value_len: Some(20),
        analyzed_at: 1700000000000,
    }
}

#[test]
fn put_and_load_stats() {
    let (_dir, cat) = make_catalog();
    cat.put_column_stats(&sample(2, "email")).unwrap();

    let loaded = cat.load_column_stats(2, 1, "users").unwrap();
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].column, "email");
    assert_eq!(loaded[0].row_count, 10000);
    assert_eq!(loaded[0].distinct_count, 9500);
}

#[test]
fn stats_of_one_database_are_invisible_to_another() {
    let (_dir, cat) = make_catalog();
    let mut other = sample(3, "email");
    other.row_count = 42;
    cat.put_column_stats(&sample(2, "email")).unwrap();
    cat.put_column_stats(&other).unwrap();

    let first = cat.load_column_stats(2, 1, "users").unwrap();
    let second = cat.load_column_stats(3, 1, "users").unwrap();
    assert_eq!(first.len(), 1, "the key is scoped by database");
    assert_eq!(second.len(), 1);
    assert_eq!(first[0].row_count, 10000);
    assert_eq!(second[0].row_count, 42);
}

#[test]
fn delete_for_collection_removes_only_that_collection() {
    let (_dir, cat) = make_catalog();
    let mut sibling = sample(2, "email");
    sibling.collection = "users_archive".into();
    cat.put_column_stats_batch(&[sample(2, "email"), sample(2, "name"), sibling])
        .unwrap();
    cat.put_column_stats(&sample(3, "email")).unwrap();

    assert_eq!(
        cat.delete_column_stats_for_collection(2, 1, "users")
            .unwrap(),
        2
    );
    assert!(cat.load_column_stats(2, 1, "users").unwrap().is_empty());
    assert_eq!(
        cat.load_column_stats(2, 1, "users_archive").unwrap().len(),
        1
    );
    assert_eq!(cat.load_column_stats(3, 1, "users").unwrap().len(), 1);
}

#[test]
fn a_batch_write_lands_every_column() {
    let (_dir, cat) = make_catalog();
    let rows = vec![sample(2, "email"), sample(2, "name"), sample(2, "age")];
    cat.put_column_stats_batch(&rows).unwrap();

    let mut loaded: Vec<String> = cat
        .load_column_stats(2, 1, "users")
        .unwrap()
        .into_iter()
        .map(|s| s.column)
        .collect();
    loaded.sort();
    assert_eq!(loaded, vec!["age", "email", "name"]);
}

#[test]
fn the_range_excludes_a_collection_sharing_a_name_prefix() {
    let (_dir, cat) = make_catalog();
    let mut sibling = sample(2, "email");
    sibling.collection = "users_archive".into();
    cat.put_column_stats(&sample(2, "email")).unwrap();
    cat.put_column_stats(&sibling).unwrap();

    let loaded = cat.load_column_stats(2, 1, "users").unwrap();
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].collection, "users");
}

#[test]
fn load_excludes_colon_delimited_sibling_collection() {
    let (_dir, cat) = make_catalog();
    let mut exact = sample(2, "id");
    exact.collection = "a".into();
    let mut sibling = sample(2, "id");
    sibling.collection = "a:b".into();
    cat.put_column_stats_batch(&[exact, sibling]).unwrap();

    let loaded = cat.load_column_stats(2, 1, "a").unwrap();
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].collection, "a");
}
