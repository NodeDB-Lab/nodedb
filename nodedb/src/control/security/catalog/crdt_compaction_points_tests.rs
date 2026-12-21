use super::*;
use tempfile::TempDir;

fn point(collection: &str, target: &str) -> StoredCompactionPoint {
    StoredCompactionPoint {
        database_id: 3,
        tenant_id: 1,
        collection: collection.to_string(),
        target_version_json: target.to_string(),
    }
}

#[test]
fn a_later_point_replaces_the_earlier_and_delete_removes_it() {
    let tmp = TempDir::new().unwrap();
    let cat = SystemCatalog::open(&tmp.path().join("system.redb")).unwrap();
    cat.put_compaction_point(&point("docs", "{\"1\":4}"))
        .unwrap();
    cat.put_compaction_point(&point("docs", "{\"1\":9}"))
        .unwrap();
    cat.put_compaction_point(&point("notes", "{\"1\":2}"))
        .unwrap();
    assert_eq!(
        cat.load_compaction_points().unwrap(),
        vec![point("docs", "{\"1\":9}"), point("notes", "{\"1\":2}")]
    );
    cat.delete_compaction_point(3, 1, "docs").unwrap();
    cat.delete_compaction_point(3, 1, "docs").unwrap();
    assert_eq!(
        cat.load_compaction_points().unwrap(),
        vec![point("notes", "{\"1\":2}")]
    );
}
