use super::*;
use crate::control::server::wal_dispatch::{
    TimeseriesIngestRecord, encode_timeseries_ingest_payload,
};
use crate::engine::timeseries::columnar_memtable::{ColumnType, ColumnValue, TimeKind};
use crate::engine::timeseries::resolved_ingest::{ResolvedTsRow, TsDriftPolicy};
use crate::event::EventSource;
use crate::event::wal_replay_scope::RowSources;
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};

const COMMIT_HLC: u64 = 7_000_000;

fn scope() -> ReplayScope {
    ReplayScope {
        database_id: DatabaseId::DEFAULT,
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        lsn: Lsn::new(42),
        sources: RowSources::committed_redo(EventSource::User),
        commit_hlc: Some(COMMIT_HLC),
    }
}

fn image(value: f64) -> Vec<u8> {
    let row = rmpv::Value::Map(vec![(rmpv::Value::from("value"), rmpv::Value::from(value))]);
    let mut bytes = Vec::new();
    rmpv::encode::write_value(&mut bytes, &row).expect("encode image");
    bytes
}

fn record(emits_events: bool, images: &[Vec<u8>]) -> Vec<u8> {
    let batch = ResolvedTsBatch {
        measurement: "metrics".into(),
        columns: vec![
            ("timestamp".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("value".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        drift: TsDriftPolicy::Refuse,
        now_ms: 1_000,
        resolved_bytes: 64,
        emits_events,
        carried_system: false,
        rows: images
            .iter()
            .enumerate()
            .map(|(i, image)| ResolvedTsRow {
                line: i as u64,
                timestamp_ms: 1_000 + i as i64,
                values: vec![
                    ColumnValue::Timestamp(1_000 + i as i64),
                    ColumnValue::Float64(i as f64),
                ],
                absent: Vec::new(),
                image: image.clone(),
            })
            .collect(),
        rejected: 0,
        first_rejection: None,
    };
    let bytes = batch.to_bytes().expect("encode batch");
    encode_timeseries_ingest_payload(TimeseriesIngestRecord {
        rls_write_check: &nodedb_types::RlsWriteCheck::already_decided_elsewhere(),
        collection: "metrics",
        payload: &bytes,
        provenance: None,
        format: RESOLVED_INGEST_FORMAT,
        default_timestamp_ms: 1_000,
    })
    .expect("encode record")
}

#[test]
fn a_resolved_batch_with_events_rebuilds_one_insert_per_row() {
    let rows = vec![image(1.0), image(2.0)];
    let mut sequence = 0;
    let events = replayed_timeseries_events(
        &record(true, &rows),
        &scope(),
        &TsOutcomeIndex::default(),
        &mut sequence,
    );

    assert_eq!(events.len(), 2);
    assert_eq!(sequence, 2);
    for (event, row) in events.iter().zip(&rows) {
        assert_eq!(event.collection.as_ref(), "metrics");
        assert_eq!(event.op, WriteOp::Insert);
        assert_eq!(event.row_id, RowId::Batch);
        assert_eq!(event.record, Some(RecordPosition::first(Lsn::new(42))));
        assert_eq!(event.commit_hlc, Some(COMMIT_HLC));
        assert_eq!(event.source, EventSource::User);
        assert_eq!(event.new_value.as_deref(), Some(row.as_slice()));
    }
}

/// An install that stored by name wrote its outcome. Catch-up rebuilds
/// one event per landed row, with the image the install stored, and none
/// for a rejected row.
#[test]
fn a_batch_with_an_install_outcome_rebuilds_only_its_landed_rows() {
    use crate::engine::timeseries::install_outcome::{
        TsInstallOutcome, batch_digest, write_install_outcome,
    };
    let dir = tempfile::tempdir().expect("tempdir");
    let payload = record(true, &[image(1.0), image(2.0)]);
    let logged = crate::wal::decode_batch_record(&payload).expect("decode record");
    let batch = ResolvedTsBatch::from_bytes(&logged.payload).expect("decode batch");
    let stored = image(9.0);
    write_install_outcome(
        dir.path(),
        42,
        TsInstallOutcome {
            collection: "metrics".into(),
            digest: batch_digest(&batch).expect("digest"),
            landed: vec![1],
            images: vec![stored.clone()],
        },
    )
    .expect("write outcome");
    let outcomes = TsOutcomeIndex::load(dir.path()).expect("load outcomes");

    let mut sequence = 0;
    let events = replayed_timeseries_events(&payload, &scope(), &outcomes, &mut sequence);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].new_value.as_deref(), Some(stored.as_slice()));
}

#[test]
fn a_resolved_batch_that_emitted_no_events_rebuilds_nothing() {
    let mut sequence = 0;
    let events = replayed_timeseries_events(
        &record(false, &[Vec::new()]),
        &scope(),
        &TsOutcomeIndex::default(),
        &mut sequence,
    );
    assert!(events.is_empty());
    assert_eq!(sequence, 0);
}

#[test]
fn an_unresolved_ingest_record_rebuilds_nothing() {
    let payload = encode_timeseries_ingest_payload(TimeseriesIngestRecord {
        rls_write_check: &nodedb_types::RlsWriteCheck::already_decided_elsewhere(),
        collection: "metrics",
        payload: b"metrics value=1",
        provenance: None,
        format: "ilp",
        default_timestamp_ms: 1_000,
    })
    .expect("encode record");
    let mut sequence = 0;
    assert!(
        replayed_timeseries_events(
            &payload,
            &scope(),
            &TsOutcomeIndex::default(),
            &mut sequence
        )
        .is_empty()
    );
    assert_eq!(sequence, 0);
}
