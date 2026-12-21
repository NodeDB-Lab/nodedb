use super::ensure_convertible_document_collection;
use crate::control::security::catalog::StoredCollection;
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::{CollectionType, PrimaryEngine, VectorPrimaryConfig};

#[test]
fn convert_allows_plain_documents_and_refuses_other_engines() {
    let schemaless = StoredCollection::new(1, "docs", "owner");
    assert!(ensure_convertible_document_collection("docs", &schemaless).is_ok());

    let mut strict = StoredCollection::new(1, "strict_docs", "owner");
    strict.collection_type = CollectionType::strict(
        StrictSchema::new(vec![
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ])
        .expect("schema"),
    );
    assert!(ensure_convertible_document_collection("strict_docs", &strict).is_ok());

    for (name, mut coll) in [
        ("kv_src", {
            let mut c = StoredCollection::new(1, "kv_src", "owner");
            c.collection_type = CollectionType::kv(
                StrictSchema::new(vec![
                    ColumnDef::required("id", ColumnType::String).with_primary_key(),
                ])
                .expect("schema"),
            );
            c
        }),
        ("col_src", {
            let mut c = StoredCollection::new(1, "col_src", "owner");
            c.collection_type = CollectionType::columnar();
            c
        }),
        ("ts_src", {
            let mut c = StoredCollection::new(1, "ts_src", "owner");
            c.collection_type = CollectionType::timeseries("ts", "1h");
            c
        }),
        ("sp_src", {
            let mut c = StoredCollection::new(1, "sp_src", "owner");
            c.collection_type = CollectionType::spatial("geom");
            c
        }),
        ("crdt_src", {
            let mut c = StoredCollection::new(1, "crdt_src", "owner");
            c.crdt = true;
            c
        }),
        ("vec_src", {
            let mut c = StoredCollection::new(1, "vec_src", "owner");
            c.primary = PrimaryEngine::Vector;
            c.vector_primary = Some(VectorPrimaryConfig {
                vector_field: "emb".to_string(),
                dim: 4,
                ..VectorPrimaryConfig::default()
            });
            c
        }),
    ] {
        let err = ensure_convertible_document_collection(name, &coll)
            .expect_err("non-document source must be refused");
        assert_eq!(err.sqlstate, "0A000", "{name}: {err:?}");
        coll.is_active = true;
    }
}
