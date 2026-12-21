use nodedb_types::Surrogate;

use crate::engine::kv::KvEngine;
use crate::engine::kv::KvPutParams;

fn put(engine: &mut KvEngine, key: &[u8], ordinal: i64) {
    let scope = engine.open_write_scope(Some(ordinal));
    engine
        .put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "kv",
            key,
            value: b"v",
            ttl_ms: 0,
            now_ms: 0,
            surrogate: Surrogate::new(u32::from(key[0])),
        })
        .expect("put");
    engine.close_write_scope(scope);
}

#[test]
fn a_collection_newest_counts_deletes() {
    let mut engine = KvEngine::new(0, 16, 0.75, 4, 64, 1000, 1024);
    assert_eq!(engine.collection_newest_ordinal(0, 1, "kv"), None);
    put(&mut engine, b"a", 100);
    put(&mut engine, b"b", 200);
    assert_eq!(engine.collection_newest_ordinal(0, 1, "kv"), Some(200));
    let scope = engine.open_write_scope(Some(300));
    engine.delete(0, 1, "kv", &[b"a".to_vec()], 0);
    engine.close_write_scope(scope);
    assert_eq!(engine.collection_newest_ordinal(0, 1, "kv"), Some(300));
    assert_eq!(engine.key_newest_ordinal(0, 1, "kv", b"a"), Some(300));
    assert_eq!(engine.key_newest_ordinal(0, 1, "kv", b"b"), Some(200));
    let all = engine.newest_ordinal_by_collection();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].newest, 300);
}
