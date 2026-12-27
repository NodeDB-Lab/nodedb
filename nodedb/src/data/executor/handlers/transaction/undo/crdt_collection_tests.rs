// SPDX-License-Identifier: BUSL-1.1

use super::*;
use crate::data::executor::core_loop::tests::make_core;
use crate::types::{DatabaseId, TenantId};

#[test]
fn undo_with_engine_existed_false_preserves_other_collections() {
    let (mut core, _tx, _rx, _dir) = make_core();
    let db = DatabaseId::DEFAULT;
    let tid = TenantId::new(1);

    let undo_entry = core
        .capture_crdt_collection_undo(db, tid, "coll_a")
        .expect("capture");
    let UndoEntry::CrdtCollection(undo) = undo_entry else {
        panic!("expected CrdtCollection");
    };
    assert!(!undo.engine_existed);

    // Simulate concurrent creation of coll_a and coll_b in the new tenant engine.
    let engine = core.get_crdt_engine(db, tid).expect("engine");
    engine
        .doc_upsert("coll_a", "d1", &[("x", loro::LoroValue::I64(1))])
        .expect("upsert a");
    engine
        .doc_upsert("coll_b", "d2", &[("y", loro::LoroValue::I64(2))])
        .expect("upsert b");

    core.apply_undo_crdt_collection(0, *undo).expect("undo");

    let engine = core
        .crdt_engines
        .get(&(db, tid))
        .expect("non-empty engine must survive");
    assert!(!engine.row_exists("coll_a", "d1"));
    assert!(engine.row_exists("coll_b", "d2"));

    // Undoing coll_b empties the engine and removes it.
    core.apply_undo_crdt_collection(
        1,
        CrdtCollectionUndo {
            database_id: db,
            tenant_id: tid,
            collection: "coll_b".into(),
            engine_existed: false,
            snapshot: None,
        },
    )
    .expect("undo b");
    assert!(!core.crdt_engines.contains_key(&(db, tid)));
}

/// The policy of another collection lives in the same engine, so an undo that
/// removes the last collection keeps the engine.
#[test]
fn an_undo_keeps_the_conflict_policy_of_another_collection() {
    let (mut core, _tx, _rx, _dir) = make_core();
    let db = DatabaseId::DEFAULT;
    let tid = TenantId::new(1);
    let UndoEntry::CrdtCollection(undo) = core
        .capture_crdt_collection_undo(db, tid, "coll_a")
        .expect("capture")
    else {
        panic!("expected CrdtCollection");
    };

    let policy = sonic_rs::to_string(&nodedb_crdt::policy::CollectionPolicy::strict())
        .expect("encode policy");
    let engine = core.get_crdt_engine(db, tid).expect("engine");
    engine
        .doc_upsert("coll_a", "d1", &[("x", loro::LoroValue::I64(1))])
        .expect("upsert a");
    engine
        .set_collection_policy("coll_b", &policy)
        .expect("set policy");

    core.apply_undo_crdt_collection(0, *undo).expect("undo");

    let engine = core.crdt_engines.get(&(db, tid)).expect("engine is kept");
    assert!(!engine.row_exists("coll_a", "d1"));
    assert!(engine.validator.policies().has("coll_b"));
}
