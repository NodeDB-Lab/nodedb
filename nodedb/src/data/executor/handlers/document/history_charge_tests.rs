use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::{StorageKey, Surrogate};

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::engine::document::store::CollectionConfig;

fn register_mode(
    core: &mut CoreLoop,
    db: DatabaseId,
    tid: TenantId,
    coll: &str,
    mode: StorageMode,
) {
    let cfg = CollectionConfig::new(coll).with_storage_mode(mode);
    core.doc_configs.insert((db, tid, coll.to_string()), cfg);
}

#[test]
fn a_restart_recharges_the_stored_history() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let (core, _tx, _rx) = make_core_with_dir(dir.path());
        let key = StorageKey::for_surrogate(Surrogate::new(1));
        core.sparse
            .put(0, 4, "docs", &key, b"v1", 100)
            .expect("put");
        core.sparse
            .put(0, 4, "docs", &key, b"v2", 200)
            .expect("put");
    }
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let slot = (
        EngineId::DocumentSchemaless,
        DatabaseId::new(0),
        TenantId::new(4),
    );
    assert!(!core.document_history_mem.contains_key(&slot));

    core.recharge_all_document_history().expect("recharge");

    let stored = core.sparse.document_history_bytes(0, 4).expect("counter");
    assert!(stored > 0);
    assert_eq!(
        core.document_history_mem.get(&slot).map(|t| t.size()),
        Some(usize::try_from(stored).expect("fits"))
    );
    assert!(!core.document_history_mem.contains_key(&(
        EngineId::DocumentStrict,
        DatabaseId::new(0),
        TenantId::new(4),
    )));
}

#[test]
fn strict_and_schemaless_history_charge_separate_engine_budgets() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let db = DatabaseId::DEFAULT;
    let tid = TenantId::new(9);
    let schema = StrictSchema::new(vec![ColumnDef::required("id", ColumnType::String)]).unwrap();
    register_mode(
        &mut core,
        db,
        tid,
        "strict_t",
        StorageMode::Strict { schema },
    );
    register_mode(&mut core, db, tid, "loose_t", StorageMode::Schemaless);

    let k = StorageKey::for_surrogate(Surrogate::new(1));
    core.sparse
        .put(0, 9, "strict_t", &k, b"old_strict", 100)
        .unwrap();
    core.sparse
        .put(0, 9, "strict_t", &k, b"new_strict", 200)
        .unwrap();
    core.sparse
        .put(0, 9, "loose_t", &k, b"old_loose_long_body", 100)
        .unwrap();
    core.sparse.put(0, 9, "loose_t", &k, b"new", 200).unwrap();

    core.recharge_document_history(db, tid).unwrap();

    let strict_charge = core
        .document_history_mem
        .get(&(EngineId::DocumentStrict, db, tid))
        .map(|t| t.size())
        .unwrap_or(0);
    let loose_charge = core
        .document_history_mem
        .get(&(EngineId::DocumentSchemaless, db, tid))
        .map(|t| t.size())
        .unwrap_or(0);
    assert!(strict_charge > 0);
    assert!(loose_charge > strict_charge);
    assert_eq!(
        (strict_charge + loose_charge) as u64,
        core.sparse.document_history_bytes(0, 9).unwrap()
    );
}
