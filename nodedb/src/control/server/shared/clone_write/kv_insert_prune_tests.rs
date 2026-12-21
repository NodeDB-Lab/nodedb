use super::*;
use nodedb_physical::physical_plan::{KvBatchIntent, KvDeclaredColumns};
use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

#[test]
fn prune_skipped_batch_entries_keeps_entry_ttls_ms_in_lockstep() {
    let mut plan = PhysicalPlan::Kv(KvOp::BatchPut {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cache"),
        declared_columns: KvDeclaredColumns::none(),
        entries: vec![
            (b"k1".to_vec(), b"v1".to_vec()),
            (b"k2".to_vec(), b"v2".to_vec()),
            (b"k3".to_vec(), b"v3".to_vec()),
        ],
        entry_ttls_ms: vec![60_000, 0, 120_000],
        intent: KvBatchIntent::InsertIfAbsent,
        surrogates: vec![Surrogate::new(1), Surrogate::new(2), Surrogate::new(3)],
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
    });
    let skip = HashSet::from([0usize]);
    prune_skipped_batch_entries(&mut plan, &skip);
    match plan {
        PhysicalPlan::Kv(KvOp::BatchPut {
            entries,
            entry_ttls_ms,
            surrogates,
            ..
        }) => {
            assert_eq!(
                entries,
                vec![
                    (b"k2".to_vec(), b"v2".to_vec()),
                    (b"k3".to_vec(), b"v3".to_vec()),
                ]
            );
            assert_eq!(entry_ttls_ms, vec![0, 120_000]);
            assert_eq!(surrogates, vec![Surrogate::new(2), Surrogate::new(3)]);
        }
        other => panic!("expected BatchPut, got {other:?}"),
    }
}
