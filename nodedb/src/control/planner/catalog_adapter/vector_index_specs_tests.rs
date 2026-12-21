use nodedb_types::{
    StoredVectorIndexParams, VectorPrimaryConfig,
    columnar::{ColumnDef, StrictSchema},
    hlc::Hlc,
};

use super::*;

#[test]
fn declared_document_vectors_default_to_l2_until_indexed() {
    let catalog = SystemCatalog::open_in_memory().expect("open catalog");

    let mut schemaless = StoredCollection::new(1, "sl_docs", "owner");
    schemaless.collection_type = CollectionType::Document(DocumentMode::Schemaless);
    schemaless.fields = vec![
        ("id".into(), "TEXT".into()),
        ("embedding".into(), "VECTOR(2)".into()),
    ];
    assert_eq!(
        collect_vector_index_specs(&catalog, 1, 1, &schemaless, &[]).expect("schemaless specs"),
        vec![VectorIndexSpec {
            field: "embedding".into(),
            metric: DistanceMetric::L2,
            dim: 2,
        }]
    );

    schemaless.fields = vec![("embedding".into(), "VECTOR(3, cosine)".into())];
    assert_eq!(
        collect_vector_index_specs(&catalog, 1, 1, &schemaless, &[]).expect("explicit type metric"),
        vec![VectorIndexSpec {
            field: "embedding".into(),
            metric: DistanceMetric::Cosine,
            dim: 3,
        }]
    );

    let schema = StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::required("emb", ColumnType::Vector(2)),
    ])
    .expect("strict schema");
    let mut strict = StoredCollection::new(1, "strict_docs", "owner");
    strict.collection_type = CollectionType::Document(DocumentMode::Strict(schema));
    assert_eq!(
        collect_vector_index_specs(&catalog, 1, 1, &strict, &[]).expect("strict specs"),
        vec![VectorIndexSpec {
            field: "emb".into(),
            metric: DistanceMetric::L2,
            dim: 2,
        }]
    );

    // An explicit collection-level CREATE VECTOR INDEX overrides the implicit
    // L2 default without leaving a duplicate field-level spec behind.
    catalog
        .put_vector_index_params(&StoredVectorIndexParams {
            database_id: 1,
            tenant_id: 1,
            collection: "strict_docs".into(),
            field_name: String::new(),
            dim: 2,
            metric: "cosine".into(),
            m: 16,
            ef_construction: 200,
            index_type: String::new(),
            pq_m: 0,
            ivf_cells: 0,
            ivf_nprobe: 0,
            modification_hlc: Hlc::ZERO,
        })
        .expect("put vector index params");
    assert_eq!(
        collect_vector_index_specs(&catalog, 1, 1, &strict, &[]).expect("indexed strict specs"),
        vec![VectorIndexSpec {
            field: String::new(),
            metric: DistanceMetric::Cosine,
            dim: 2,
        }]
    );

    let mut vp = StoredCollection::new(1, "vp_docs", "owner");
    vp.collection_type = CollectionType::Document(DocumentMode::Schemaless);
    vp.vector_primary = Some(VectorPrimaryConfig {
        vector_field: "vec".into(),
        dim: 4,
        metric: DistanceMetric::L2,
        ..VectorPrimaryConfig::default()
    });
    assert_eq!(
        collect_vector_index_specs(&catalog, 1, 1, &vp, &[]).expect("vp specs"),
        vec![VectorIndexSpec {
            field: "vec".into(),
            metric: DistanceMetric::L2,
            dim: 4,
        }]
    );
}

#[test]
fn ready_stored_indexes_are_included_and_building_are_excluded() {
    use crate::control::security::catalog::StoredIndex;

    let catalog = SystemCatalog::open_in_memory().expect("open catalog");
    let mut coll = StoredCollection::new(1, "docs", "owner");
    coll.collection_type = CollectionType::Document(DocumentMode::Schemaless);
    coll.indexes = vec![
        StoredIndex {
            name: "idx_embedding_ready".into(),
            field: "$.embedding".into(),
            unique: false,
            case_insensitive: false,
            predicate: None,
            state: IndexBuildState::Ready,
            owner: "owner".into(),
        },
        StoredIndex {
            name: "idx_other_building".into(),
            field: "$.other".into(),
            unique: false,
            case_insensitive: false,
            predicate: None,
            state: IndexBuildState::Building,
            owner: "owner".into(),
        },
    ];

    let specs =
        collect_vector_index_specs(&catalog, 1, 1, &coll, &[]).expect("stored indexes specs");
    assert_eq!(
        specs,
        vec![VectorIndexSpec {
            field: "embedding".into(),
            metric: DistanceMetric::Cosine,
            dim: 0,
        }]
    );
}
