use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;

const TID: u64 = 1;
const COLL: &str = "crash_vec";
const FIELD: &str = "embedding";

fn stored(metric: &str, m: usize, ef: usize) -> nodedb_types::StoredVectorIndexParams {
    stored_in_database(crate::types::DatabaseId::DEFAULT.as_u64(), metric, m, ef)
}

fn stored_in_database(
    database_id: u64,
    metric: &str,
    m: usize,
    ef: usize,
) -> nodedb_types::StoredVectorIndexParams {
    nodedb_types::StoredVectorIndexParams {
        database_id,
        tenant_id: TID,
        collection: COLL.to_string(),
        field_name: FIELD.to_string(),
        dim: 4,
        metric: metric.to_string(),
        m,
        ef_construction: ef,
        index_type: String::new(),
        pq_m: 0,
        ivf_cells: 0,
        ivf_nprobe: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

/// Seeding a catalog entry populates both `vector_params` and
/// `index_configs` under the `DatabaseId::DEFAULT` field-qualified key,
/// mapping the metric string and applying zero-value defaults exactly as
/// a live CREATE would.
#[test]
fn seed_populates_params_and_config() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());

    core.seed_vector_index_params(&[stored("cosine", 0, 0)]);

    let db = crate::types::DatabaseId::DEFAULT.as_u64();
    let key = crate::data::executor::core_loop::CoreLoop::vector_index_key(db, TID, COLL, FIELD);

    let params = core.vector_params.get(&key).expect("params seeded");
    assert_eq!(params.metric, DistanceMetric::Cosine);
    assert_eq!(params.m, 16, "zero m defaults to 16");
    assert_eq!(params.m0, 32);
    assert_eq!(params.ef_construction, 200, "zero ef defaults to 200");

    let config = core.index_configs.get(&key).expect("config seeded");
    assert_eq!(config.index_type, IndexType::Hnsw);
    assert_eq!(config.pq_m, 8);
    assert_eq!(config.ivf_cells, 256);
    assert_eq!(config.ivf_nprobe, 16);
}

/// Explicit non-default values pass through unchanged and the metric
/// alias ("euclidean" -> L2) maps the same way the live handler does.
#[test]
fn seed_respects_explicit_values_and_metric_alias() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());

    core.seed_vector_index_params(&[stored("euclidean", 32, 400)]);

    let db = crate::types::DatabaseId::DEFAULT.as_u64();
    let key = crate::data::executor::core_loop::CoreLoop::vector_index_key(db, TID, COLL, FIELD);
    let params = core.vector_params.get(&key).expect("params seeded");
    assert_eq!(params.metric, DistanceMetric::L2);
    assert_eq!(params.m, 32);
    assert_eq!(params.m0, 64);
    assert_eq!(params.ef_construction, 400);
}

/// An index created outside the default database must seed under its own
/// database, not under `DatabaseId::DEFAULT`. Keying it anywhere else
/// loses the index across a restart.
#[test]
fn an_index_in_a_non_default_database_seeds_under_that_database() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let (mut core, _wal, _guard) = make_core_with_dir(dir.path());
    const DB: u64 = 7;

    core.seed_vector_index_params(&[stored_in_database(DB, "l2", 32, 400)]);

    let owning = CoreLoop::vector_index_key(DB, TID, COLL, FIELD);
    assert!(
        core.vector_params.contains_key(&owning),
        "the index must be keyed under the database that owns it"
    );
    let default_key =
        CoreLoop::vector_index_key(crate::types::DatabaseId::DEFAULT.as_u64(), TID, COLL, FIELD);
    assert!(
        !core.vector_params.contains_key(&default_key),
        "keying under the default database is what loses the index on restart"
    );
}
