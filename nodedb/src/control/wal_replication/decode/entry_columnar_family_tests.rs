use crate::control::wal_replication::decode;
use crate::types::{DatabaseId, TenantId, VShardId};
use nodedb_physical::physical_plan::{PhysicalPlan, TimeseriesOp};
use nodedb_types::QualifiedCollection;

#[test]
fn a_replicated_timeseries_ingest_carries_the_proposers_instant() {
    let plan = PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
        payload: b"resolved rows".to_vec(),
        // A proposal carries resolved rows; the encoder does not read them.
        format: crate::engine::timeseries::resolved_ingest::RESOLVED_INGEST_FORMAT.to_string(),
        wal_lsn: None,
        surrogates: Vec::new(),
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::already_decided_elsewhere(),
        returning: None,
        rls_filters: Vec::new(),
    });
    let before = crate::engine::kv::current_ms();
    let write = crate::control::wal_replication::ReplicableWrite::decide_for_replication(&plan)
        .expect("decide");
    let entry = crate::control::wal_replication::encode::to_replicated_entry(
        TenantId::new(1),
        DatabaseId::DEFAULT,
        VShardId::new(0),
        &write,
    )
    .expect("encode")
    .expect("a timeseries ingest replicates");
    let after = crate::engine::kv::current_ms();

    let bytes = entry.to_bytes();
    let (_, _, _, resolved_now_ms) = decode::decode_replicated_entry(&bytes)
        .expect("decode")
        .expect("an entry");
    let instant = resolved_now_ms.expect("the ingest carries an instant");
    assert!((before..=after).contains(&instant));
    // Every replica decodes the same bytes, so every replica stamps alike.
    let (_, _, _, again) = decode::decode_replicated_entry(&bytes)
        .expect("decode")
        .expect("an entry");
    assert_eq!(again, Some(instant));

    // A leader-stamped entry stamps the batch with the millisecond of the
    // leader's ordinal, the clock a pinned cut folds into.
    let mut stamped = entry;
    stamped.system_ordinal = 1_800_000_000_123 * nodedb_types::NANOS_PER_MS + 42;
    let (_, _, _, leader_ms) = decode::decode_replicated_entry(&stamped.to_bytes())
        .expect("decode")
        .expect("an entry");
    assert_eq!(leader_ms, Some(1_800_000_000_123));
}
