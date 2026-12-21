use super::*;
use crate::data::executor::handlers::spill::tiered::SpillSpace;
use crate::data::executor::handlers::transaction::stage_write::kv_row_identity;

fn coll_key() -> (DatabaseId, TenantId, String) {
    (DatabaseId::new(1), TenantId::new(1), "cache".to_string())
}

/// Stage the same writes into `overlay`: puts, overwrites, tombstones,
/// a TTL on a put, and TTL-only rows.
fn stage(overlay: &mut TxnOverlay) {
    let coll = coll_key();
    for n in 0..120u32 {
        let key = format!("k{n:03}");
        overlay
            .insert_put(
                coll.clone(),
                n + 1,
                &kv_row_identity(key.as_bytes()),
                vec![n as u8; 40],
            )
            .unwrap();
    }
    for n in (0..120u32).step_by(7) {
        let key = format!("k{n:03}");
        overlay
            .insert_put(
                coll.clone(),
                n + 1,
                &kv_row_identity(key.as_bytes()),
                vec![0xee; 12],
            )
            .unwrap();
    }
    for n in (3..120u32).step_by(11) {
        let key = format!("k{n:03}");
        overlay
            .insert_tombstone(coll.clone(), n + 1, &kv_row_identity(key.as_bytes()))
            .unwrap();
    }
    overlay
        .set_ttl(
            coll.clone(),
            9,
            &kv_row_identity(b"k008"),
            StagedTtl::ExpireAt(5_000),
        )
        .unwrap();
    overlay
        .set_ttl(
            coll.clone(),
            900,
            &kv_row_identity(b"base-only"),
            StagedTtl::Persist,
        )
        .unwrap();
    overlay
        .set_ttl(
            coll,
            901,
            &kv_row_identity(b"base-ttl"),
            StagedTtl::ExpireAt(7_000),
        )
        .unwrap();
}

fn resolve(overlay: &TxnOverlay) -> Vec<RedoSubRecord> {
    let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
    serialize_kv_collection(overlay, &coll_key(), "cache", &mut ops).unwrap();
    ops
}

/// An overlay that spilled after every write resolves to the same redo
/// ops, in the same order, as one that held every write in RAM.
#[test]
fn a_spilled_overlay_resolves_like_an_in_memory_one() {
    let dir = tempfile::tempdir().unwrap();
    let mut hot = TxnOverlay::new();
    let mut spilled = TxnOverlay::with_spill(SpillSpace::new(dir.path().join("t"), "doc", 0));
    stage(&mut hot);
    stage(&mut spilled);
    assert!(spilled.spilled_heap_bytes() > 0);
    assert_eq!(hot.spilled_heap_bytes(), 0);

    let expected = resolve(&hot);
    assert_eq!(expected.len(), 122, "120 rows plus two TTL-only rows");
    assert_eq!(resolve(&spilled), expected);
}
