use std::time::{Duration, Instant};

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::engine::vector::collection::VectorCollection;
use crate::engine::vector::distance::DistanceMetric;
use crate::engine::vector::hnsw::HnswParams;
use crate::types::{DatabaseId, TenantId};

const SEGMENTS: usize = 6;
const PER_SEGMENT: usize = 8;

/// A collection holding `SEGMENTS` sealed-but-unbuilt segments, as a
/// restart leaves one whose builds had not finished.
fn unbuilt_collection(memory: &nodedb_mem::ScopedMemory) -> VectorCollection {
    let params = HnswParams {
        metric: DistanceMetric::L2,
        ..HnswParams::default()
    };
    let mut coll = VectorCollection::with_seal_threshold(2, params, PER_SEGMENT);
    for s in 0..SEGMENTS {
        for i in 0..PER_SEGMENT {
            let n = (s * PER_SEGMENT + i) as f32;
            coll.insert(vec![n, (i % 3) as f32]).unwrap();
        }
        // The request is dropped: the build never reached a builder.
        coll.seal("lost", memory.clone()).unwrap();
    }
    coll
}

#[test]
fn unbuilt_segments_queue_past_the_bounded_queue_and_all_install() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let key: VectorIndexKey = (DatabaseId::DEFAULT, TenantId::new(1), "docs:emb".into());
    let memory = core.vector_build_memory(&key);
    core.vector_collections
        .insert(key.clone(), unbuilt_collection(&memory));

    core.queue_unbuilt_segments();
    assert_eq!(core.vector_builds.pending_for(&key), SEGMENTS);

    let deadline = Instant::now() + Duration::from_secs(20);
    while core.vector_builds.pending_total() > 0 {
        assert!(Instant::now() < deadline, "builds did not finish");
        std::thread::sleep(Duration::from_millis(10));
        core.poll_build_completions();
    }

    let coll = core.vector_collections.get(&key).expect("collection");
    let stats = coll.stats();
    assert_eq!(stats.sealed_count, SEGMENTS);
    assert_eq!(stats.building_count, 0);
    assert_eq!(stats.builds_completed, SEGMENTS as u64);
    // Every node kept its id through the build.
    for id in [0u32, 7, 8, 47] {
        let hit = &coll
            .search(&[id as f32, (id as usize % PER_SEGMENT % 3) as f32], 1, 64)
            .unwrap()[0];
        assert_eq!(hit.id, id);
    }
}

#[test]
fn a_rebuild_goes_through_the_builder_and_keeps_ids() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let key: VectorIndexKey = (DatabaseId::DEFAULT, TenantId::new(1), "docs:emb".into());
    let memory = core.vector_build_memory(&key);
    core.vector_collections
        .insert(key.clone(), unbuilt_collection(&memory));
    core.queue_unbuilt_segments();
    let deadline = Instant::now() + Duration::from_secs(20);
    while core.vector_builds.pending_total() > 0 {
        assert!(Instant::now() < deadline, "builds did not finish");
        std::thread::sleep(Duration::from_millis(10));
        core.poll_build_completions();
    }
    if let Some(coll) = core.vector_collections.get_mut(&key) {
        coll.delete(9);
    }

    assert_eq!(core.queue_vector_rebuild(&key), SEGMENTS);
    while core.vector_builds.pending_total() > 0 {
        assert!(Instant::now() < deadline, "rebuilds did not finish");
        std::thread::sleep(Duration::from_millis(10));
        core.poll_build_completions();
    }

    let coll = core.vector_collections.get(&key).expect("collection");
    assert_eq!(coll.stats().builds_completed, 2 * SEGMENTS as u64);
    assert!(!coll.is_live(9), "a tombstone carries over");
    assert_eq!(coll.len(), SEGMENTS * PER_SEGMENT, "no node added or lost");
    let hit = &coll.search(&[40.0, 0.0], 1, 64).unwrap()[0];
    assert_eq!(hit.id, 40);
}

/// Install every queued build, failing the test past `deadline`.
fn drain_builds(core: &mut CoreLoop, deadline: Instant) {
    while core.vector_builds.pending_total() > 0 {
        assert!(Instant::now() < deadline, "builds did not finish");
        std::thread::sleep(Duration::from_millis(10));
        core.poll_build_completions();
    }
}

#[test]
fn a_restored_graph_codec_rebuilds_through_the_builder() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let key: VectorIndexKey = (DatabaseId::DEFAULT, TenantId::new(1), "docs:emb".into());
    let memory = core.vector_build_memory(&key);
    let mut coll = unbuilt_collection(&memory);
    coll.set_quantization(nodedb_types::VectorQuantization::Binary);
    core.vector_collections.insert(key.clone(), coll);
    let deadline = Instant::now() + Duration::from_secs(20);
    core.queue_unbuilt_segments();
    drain_builds(&mut core, deadline);

    // A checkpoint stores no graph codec: every restored segment lacks it.
    let bytes = core
        .vector_collections
        .get(&key)
        .expect("collection")
        .checkpoint_to_bytes(None)
        .expect("checkpoint");
    let restored = VectorCollection::from_checkpoint(&bytes, None, memory).expect("restore");
    assert_eq!(restored.sealed_ids_missing_codec().len(), SEGMENTS);
    core.vector_collections.insert(key.clone(), restored);

    core.queue_unbuilt_segments();
    drain_builds(&mut core, deadline);

    let coll = core.vector_collections.get(&key).expect("collection");
    assert!(coll.sealed_ids_missing_codec().is_empty());
    assert_eq!(
        coll.stats().quantization,
        nodedb_types::VectorIndexQuantization::Binary
    );
    assert_eq!(coll.len(), SEGMENTS * PER_SEGMENT, "no node added or lost");
}
