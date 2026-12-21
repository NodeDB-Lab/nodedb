use super::*;

use nodedb_types::DatabaseId;
use nodedb_wal::record::{RecordType, SURROGATE_BIND_PAYLOAD_MAX, SurrogateBindBatchPayload};

#[test]
fn noop_appender_succeeds() {
    let a = NoopWalAppender;
    a.record_alloc_to_wal(123).unwrap();
    a.record_alloc_to_wal(u32::MAX).unwrap();
}

fn bind_records(wal: &WalManager) -> Vec<nodedb_wal::WalRecord> {
    wal.replay()
        .unwrap()
        .into_iter()
        .filter(|r| {
            RecordType::from_raw(r.logical_record_type()) == Some(RecordType::SurrogateBindBatch)
        })
        .collect()
}

#[test]
fn empty_bind_batch_appends_no_record() {
    let dir = tempfile::tempdir().unwrap();
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).unwrap());
    let appender = WalSurrogateAppender::new(Arc::clone(&wal));
    appender
        .record_binds_to_wal(
            CollectionKey::from_bare(DatabaseId::DEFAULT, "users"),
            TenantId::new(3),
            &[],
        )
        .unwrap();
    assert!(bind_records(&wal).is_empty());
}

/// A 5,000-row batch lands as a handful of slot-sized records, not one
/// record per row, and replay sees every binding in order.
#[test]
fn large_bind_batch_appends_few_slot_sized_records() {
    let dir = tempfile::tempdir().unwrap();
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).unwrap());
    let appender = WalSurrogateAppender::new(Arc::clone(&wal));
    let pks: Vec<Vec<u8>> = (0..5_000u32)
        .map(|i| format!("row-{i:08}").into_bytes())
        .collect();
    let binds: Vec<(u32, &[u8])> = pks
        .iter()
        .enumerate()
        .map(|(i, pk)| (i as u32 + 1, pk.as_slice()))
        .collect();
    appender
        .record_binds_to_wal(
            CollectionKey::from_bare(DatabaseId::DEFAULT, "users"),
            TenantId::new(3),
            &binds,
        )
        .unwrap();

    let records = bind_records(&wal);
    assert!(
        !records.is_empty() && records.len() < 10,
        "expected a few batch records, got {}",
        records.len()
    );
    let mut replayed: Vec<(u32, Vec<u8>)> = Vec::new();
    for record in &records {
        assert_eq!(record.header.tenant_id, 3);
        assert!(record.payload.len() <= SURROGATE_BIND_PAYLOAD_MAX);
        let batch = SurrogateBindBatchPayload::from_bytes(&record.payload).unwrap();
        assert_eq!(batch.collection, "users");
        replayed.extend(batch.entries);
    }
    let expected: Vec<(u32, Vec<u8>)> = binds.iter().map(|&(s, pk)| (s, pk.to_vec())).collect();
    assert_eq!(replayed, expected);
}
