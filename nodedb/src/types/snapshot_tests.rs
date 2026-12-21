use super::*;

/// Round-trip for the `surrogate_pk` field: a snapshot carrying bindings
/// survives encode→decode intact.
#[test]
fn surrogate_pk_round_trips() {
    let snap = TenantDataSnapshot {
        surrogate_pk: vec![
            SurrogateBindEntry {
                database_id: 0,
                tenant_id: 7,
                collection: "users".to_string(),
                pk: b"row-0".to_vec(),
                surrogate: 1,
            },
            SurrogateBindEntry {
                database_id: 1025,
                tenant_id: 7,
                collection: "users".to_string(),
                pk: b"row-1".to_vec(),
                surrogate: 2,
            },
        ],
        ..Default::default()
    };
    let bytes = zerompk::to_msgpack_vec(&snap).expect("encode snapshot with surrogate_pk");
    let decoded: TenantDataSnapshot =
        zerompk::from_msgpack(&bytes).expect("decode snapshot with surrogate_pk");
    assert_eq!(decoded.surrogate_pk, snap.surrogate_pk);
}

/// Blob round-trip: `TsFlushedCollectionBlob` with one partition containing
/// fake files and meta_bytes survives msgpack encode → decode intact.
#[test]
fn flushed_collection_blob_round_trips() {
    let partition = TsFlushedPartitionBlob {
        dir_name: "ts-20240101-000000_20240102-000000".to_string(),
        meta_bytes: b"fake-meta".to_vec(),
        files: vec![
            ("schema.json".to_string(), b"{\"v\":1}".to_vec()),
            ("col_ts.col".to_string(), b"\x00\x01\x02".to_vec()),
        ],
    };
    let blob = TsFlushedCollectionBlob {
        collection_key: "1:42:metrics".to_string(),
        partitions: vec![partition],
        cagg_image: vec![1, 2, 3],
        cagg_copy_image: vec![4, 5],
    };

    let bytes = zerompk::to_msgpack_vec(&blob).expect("encode blob");
    let decoded: TsFlushedCollectionBlob = zerompk::from_msgpack(&bytes).expect("decode blob");

    assert_eq!(decoded.collection_key, "1:42:metrics");
    assert_eq!(decoded.partitions.len(), 1);
    let p = &decoded.partitions[0];
    assert_eq!(p.dir_name, "ts-20240101-000000_20240102-000000");
    assert_eq!(p.meta_bytes, b"fake-meta");
    assert_eq!(p.files.len(), 2);
    assert_eq!(p.files[0].0, "schema.json");
    assert_eq!(p.files[1].0, "col_ts.col");
    assert_eq!(p.files[1].1, b"\x00\x01\x02");
    assert_eq!(decoded.cagg_image, vec![1, 2, 3]);
}

/// Round-trip: `vector_params` and `index_configs` survive msgpack
/// encode → decode with non-default values.
///
/// The test seeds no params on a live CoreLoop. It exercises the struct
/// wire format in isolation, because `TenantDataSnapshot` is the boundary
/// type.
#[test]
fn vector_params_and_index_configs_round_trip() {
    use nodedb_types::hnsw::HnswParams;
    use nodedb_vector::index_config::{IndexConfig, IndexType};

    // Non-default HnswParams (m=32 vs default 16, ef_construction=400 vs 200).
    let non_default_params = HnswParams {
        m: 32,
        m0: 64,
        ef_construction: 400,
        metric: nodedb_types::vector_distance::DistanceMetric::Cosine,
        dtype: nodedb_types::vector_dtype::VectorStorageDtype::F32,
    };
    let non_default_cfg = IndexConfig {
        hnsw: non_default_params.clone(),
        index_type: IndexType::HnswPq,
        pq_m: 16,
        ivf_cells: 512,
        ivf_nprobe: 32,
        declared_dim: 128,
    };

    let params_bytes = zerompk::to_msgpack_vec(&non_default_params).expect("encode HnswParams");
    let cfg_bytes = zerompk::to_msgpack_vec(&non_default_cfg).expect("encode IndexConfig");

    let snap = TenantDataSnapshot {
        vector_params: vec![("1:42:embeddings".to_string(), params_bytes)],
        index_configs: vec![("1:42:embeddings".to_string(), cfg_bytes)],
        ..Default::default()
    };

    let encoded = zerompk::to_msgpack_vec(&snap).expect("encode snapshot");
    let decoded: TenantDataSnapshot = zerompk::from_msgpack(&encoded).expect("decode snapshot");

    assert_eq!(
        decoded.vector_params.len(),
        1,
        "vector_params must survive round-trip"
    );
    assert_eq!(decoded.vector_params[0].0, "1:42:embeddings");
    let decoded_params: HnswParams =
        zerompk::from_msgpack(&decoded.vector_params[0].1).expect("decode HnswParams");
    assert_eq!(decoded_params.m, 32, "non-default m must be preserved");
    assert_eq!(
        decoded_params.ef_construction, 400,
        "non-default ef_construction must be preserved"
    );

    assert_eq!(
        decoded.index_configs.len(),
        1,
        "index_configs must survive round-trip"
    );
    assert_eq!(decoded.index_configs[0].0, "1:42:embeddings");
    let decoded_cfg: IndexConfig =
        zerompk::from_msgpack(&decoded.index_configs[0].1).expect("decode IndexConfig");
    assert_eq!(
        decoded_cfg.index_type,
        IndexType::HnswPq,
        "non-default index_type must be preserved"
    );
    assert_eq!(decoded_cfg.pq_m, 16, "non-default pq_m must be preserved");
}

/// Round-trip: `crdt_constraints` survives msgpack encode → decode intact,
/// and each inner blob decodes back into the exact `nodedb_crdt::Constraint`
/// it was encoded from.
#[test]
fn crdt_constraints_round_trip() {
    let unique = nodedb_crdt::Constraint {
        name: "users_email_unique".to_string(),
        collection: "users".to_string(),
        field: "email".to_string(),
        kind: nodedb_crdt::ConstraintKind::Unique,
    };
    let not_null = nodedb_crdt::Constraint {
        name: "users_email_not_null".to_string(),
        collection: "users".to_string(),
        field: "email".to_string(),
        kind: nodedb_crdt::ConstraintKind::NotNull,
    };
    let unique_bytes = zerompk::to_msgpack_vec(&unique).expect("encode Unique constraint");
    let not_null_bytes = zerompk::to_msgpack_vec(&not_null).expect("encode NotNull constraint");

    let snap = TenantDataSnapshot {
        crdt_constraints: vec![CrdtConstraintEntry {
            database_id: 0,
            tenant_id: 7,
            collection: "users".to_string(),
            version: 3,
            constraints: vec![unique_bytes, not_null_bytes],
        }],
        ..Default::default()
    };

    let bytes = zerompk::to_msgpack_vec(&snap).expect("encode snapshot with crdt_constraints");
    let decoded: TenantDataSnapshot =
        zerompk::from_msgpack(&bytes).expect("decode snapshot with crdt_constraints");

    assert_eq!(decoded.crdt_constraints.len(), 1);
    let entry = &decoded.crdt_constraints[0];
    let encoded = &entry.constraints;
    assert_eq!(entry.database_id, 0);
    assert_eq!(entry.tenant_id, 7);
    assert_eq!(entry.collection, "users");
    assert_eq!(entry.version, 3);
    assert_eq!(encoded.len(), 2);

    let decoded_unique: nodedb_crdt::Constraint =
        zerompk::from_msgpack(&encoded[0]).expect("decode Unique constraint");
    assert_eq!(decoded_unique, unique);
    let decoded_not_null: nodedb_crdt::Constraint =
        zerompk::from_msgpack(&encoded[1]).expect("decode NotNull constraint");
    assert_eq!(decoded_not_null, not_null);
}
