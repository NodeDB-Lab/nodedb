use super::*;
use nodedb_types::VectorModelMetadata;

fn make_catalog() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().unwrap();
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    (dir, catalog)
}

fn entry(database_id: u64, collection: &str, column: &str) -> VectorModelEntry {
    VectorModelEntry {
        database_id,
        tenant_id: 1,
        collection: collection.into(),
        column: column.into(),
        metadata: VectorModelMetadata {
            model: "all-MiniLM-L6-v2".into(),
            dimensions: 384,
            created_at: "2026-01-01".into(),
            strict_dimensions: true,
        },
    }
}

#[test]
fn put_and_get_roundtrip() {
    let (_dir, cat) = make_catalog();
    cat.put_vector_model(&entry(2, "chunks", "embedding"))
        .unwrap();

    let stored = cat.get_vector_model(2, 1, "chunks", "embedding").unwrap();
    assert_eq!(stored.unwrap().metadata.dimensions, 384);
}

#[test]
fn a_row_of_one_database_is_invisible_to_another() {
    let (_dir, cat) = make_catalog();
    cat.put_vector_model(&entry(2, "chunks", "embedding"))
        .unwrap();

    assert!(
        cat.get_vector_model(3, 1, "chunks", "embedding")
            .unwrap()
            .is_none(),
        "the key is scoped by database"
    );
}

#[test]
fn listing_a_tenant_excludes_another_database() {
    let (_dir, cat) = make_catalog();
    cat.put_vector_model(&entry(2, "chunks", "embedding"))
        .unwrap();
    cat.put_vector_model(&entry(3, "chunks", "embedding"))
        .unwrap();

    assert_eq!(cat.list_vector_models(2, 1).unwrap().len(), 1);
    assert_eq!(cat.list_vector_models(3, 1).unwrap().len(), 1);
}

#[test]
fn listing_a_collection_excludes_a_name_prefix_sibling() {
    let (_dir, cat) = make_catalog();
    cat.put_vector_model(&entry(2, "chunks", "embedding"))
        .unwrap();
    cat.put_vector_model(&entry(2, "chunks_archive", "embedding"))
        .unwrap();

    let listed = cat
        .list_vector_models_for_collection(2, 1, "chunks")
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].collection, "chunks");
}

#[test]
fn deleting_a_collection_removes_every_column_row() {
    let (_dir, cat) = make_catalog();
    cat.put_vector_model(&entry(2, "chunks", "embedding"))
        .unwrap();
    cat.put_vector_model(&entry(2, "chunks", "image_embedding"))
        .unwrap();
    cat.put_vector_model(&entry(2, "chunks_archive", "embedding"))
        .unwrap();

    assert_eq!(
        cat.delete_vector_models_for_collection(2, 1, "chunks")
            .unwrap(),
        2
    );
    assert!(
        cat.list_vector_models_for_collection(2, 1, "chunks")
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        cat.list_vector_models_for_collection(2, 1, "chunks_archive")
            .unwrap()
            .len(),
        1,
        "the prefix sibling keeps its row"
    );
}

#[test]
fn deleting_one_column_leaves_its_siblings() {
    let (_dir, cat) = make_catalog();
    cat.put_vector_model(&entry(2, "chunks", "embedding"))
        .unwrap();
    cat.put_vector_model(&entry(2, "chunks", "image_embedding"))
        .unwrap();

    assert!(
        cat.delete_vector_model(2, 1, "chunks", "embedding")
            .unwrap()
    );
    assert!(
        !cat.delete_vector_model(2, 1, "chunks", "embedding")
            .unwrap()
    );
    assert_eq!(
        cat.list_vector_models_for_collection(2, 1, "chunks")
            .unwrap()
            .len(),
        1
    );
}
