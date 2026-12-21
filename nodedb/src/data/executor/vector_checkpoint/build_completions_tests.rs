use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::engine::vector::collection::VectorCollection;
use crate::engine::vector::distance::DistanceMetric;
use crate::engine::vector::hnsw::HnswParams;
use crate::types::{DatabaseId, TenantId};

/// A memory scope whose vector budget holds `bytes`.
fn tight_memory(bytes: usize) -> nodedb_mem::ScopedMemory {
    use nodedb_mem::{EngineId, EngineLimits, GovernorConfig, MemoryGovernor};
    let governor = std::sync::Arc::new(
        MemoryGovernor::new(GovernorConfig {
            global_ceiling: bytes * EngineId::ALL.len(),
            engine_limits: EngineLimits::uniform(bytes),
        })
        .expect("tight governor"),
    );
    nodedb_mem::ScopedMemory::new(
        governor,
        DatabaseId::DEFAULT,
        TenantId::new(1),
        EngineId::Vector,
    )
}

/// A core holding one collection with one unbuilt segment of eight
/// vectors, and the finished build of that segment under `memory`.
fn core_with_built_segment(
    dir: &std::path::Path,
    coll: VectorCollection,
    memory: nodedb_mem::ScopedMemory,
) -> (CoreLoop, VectorIndexKey, BuildComplete) {
    let (mut core, _tx, _rx) = make_core_with_dir(dir);
    let key: VectorIndexKey = (DatabaseId::DEFAULT, TenantId::new(1), "docs:emb".into());
    let mut coll = coll;
    for i in 0..8u32 {
        coll.insert(vec![i as f32, 1.0, 2.0, 3.0]).unwrap();
    }
    let build_key = CoreLoop::vector_build_key(&key);
    let req = coll.seal(&build_key, memory).expect("seal");
    let segment_id = req.segment_id;
    core.vector_collections.insert(key.clone(), coll);
    let built = crate::engine::vector::builder::build_segment(7, req).expect("the graph builds");
    let complete = BuildComplete {
        key: build_key,
        segment_id,
        kind: BuildKind::Seal,
        result: Ok(built),
    };
    (core, key, complete)
}

fn l2() -> HnswParams {
    HnswParams {
        metric: DistanceMetric::L2,
        ..HnswParams::default()
    }
}

#[test]
fn a_codec_over_budget_installs_the_graph_and_queues_a_retry() {
    let dir = tempfile::tempdir().expect("tempdir");
    let coll = VectorCollection::with_seal_threshold(4, l2(), 8);
    let (mut core, key, complete) = core_with_built_segment(dir.path(), coll, tight_memory(64));

    core.install_build(complete);

    let coll = core.vector_collections.get(&key).expect("collection");
    let stats = coll.stats();
    assert_eq!(stats.building_count, 0, "the graph is installed");
    assert_eq!(stats.builds_failed, 1, "the codec error is reported");
    assert_eq!(coll.search(&[5.0, 1.0, 2.0, 3.0], 1, 64).unwrap()[0].id, 5);
    assert_eq!(
        core.vector_builds
            .delayed
            .iter()
            .map(|d| d.job.kind)
            .collect::<Vec<_>>(),
        vec![
            crate::data::executor::core_loop::vector_build_queue::BuildJobKind::Rebuild {
                base_id: 0
            }
        ],
        "a budget refusal queues a codec rebuild"
    );
}

#[test]
fn a_codec_shape_error_installs_the_graph_and_is_not_retried() {
    let dir = tempfile::tempdir().expect("tempdir");
    // pq_m 3 does not divide dim 4.
    let coll = VectorCollection::with_seal_threshold_and_pq_config(4, l2(), 3, 8);
    let memory = tight_memory(1 << 40);
    let (mut core, key, complete) = core_with_built_segment(dir.path(), coll, memory);

    core.install_build(complete);

    let coll = core.vector_collections.get(&key).expect("collection");
    assert_eq!(coll.stats().building_count, 0, "the graph is installed");
    assert_eq!(coll.stats().builds_failed, 1, "the codec error is reported");
    assert!(core.vector_builds.delayed.is_empty(), "no retry");
    assert!(
        coll.sealed_ids_missing_codec().is_empty(),
        "a refused codec is not queued again"
    );
}
