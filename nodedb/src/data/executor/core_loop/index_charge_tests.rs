use nodedb_types::Surrogate;

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::engine::vector::collection::VectorCollection;
use crate::engine::vector::hnsw::HnswParams;

fn charged(core: &super::super::CoreLoop, key: &IndexChargeKey) -> usize {
    core.maintenance
        .version_purge
        .index_charges
        .get(key)
        .map_or(0, |(bytes, _)| *bytes)
}

/// N inserts move the charge by exactly the bytes the index reports,
/// with no maintenance pass in between, and a drop releases it.
#[test]
fn every_insert_moves_the_charge_by_its_exact_bytes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let db = DatabaseId::DEFAULT;
    let tenant = TenantId::new(1);
    let vkey = (db, tenant, "emb".to_string());
    core.vector_collections.insert(
        vkey.clone(),
        VectorCollection::new(4, HnswParams::default()),
    );
    let key = IndexChargeKey::Vector(vkey.clone());
    core.recharge_tenant_indexes(db, tenant);
    let base_allocated = core.governor.budget(EngineId::Vector).allocated();

    for ordinal in 1..=50 {
        let before = charged(&core, &key);
        let resident_before = core.vector_collections[&vkey].resident_bytes();
        core.vector_collections
            .get_mut(&vkey)
            .expect("index")
            .insert_at(
                vec![ordinal as f32, 0.0, 0.0, 1.0],
                Surrogate::new(1),
                ordinal,
            )
            .expect("insert");
        core.recharge_tenant_indexes(db, tenant);
        let resident_after = core.vector_collections[&vkey].resident_bytes();
        assert_eq!(charged(&core, &key), resident_after, "insert {ordinal}");
        assert_eq!(
            charged(&core, &key) - before,
            resident_after - resident_before,
            "insert {ordinal} moves the charge by its own bytes"
        );
    }
    assert_eq!(
        core.governor.budget(EngineId::Vector).allocated() - base_allocated,
        core.vector_collections[&vkey].resident_bytes(),
        "the governor holds exactly the index's bytes"
    );

    core.vector_collections.remove(&vkey);
    core.recharge_tenant_indexes(db, tenant);
    assert_eq!(
        charged(&core, &key),
        0,
        "a dropped index releases its charge"
    );
    assert_eq!(
        core.governor.budget(EngineId::Vector).allocated(),
        base_allocated
    );
}
