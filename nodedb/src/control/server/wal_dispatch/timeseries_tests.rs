use super::*;
use crate::wal::manager::{NO_APPLY_KEY, WalManager};
use nodedb_physical::physical_plan::PhysicalPlan;

fn open_wal(dir: &std::path::Path) -> WalManager {
    WalManager::open_for_testing(&dir.join("test.wal")).expect("open wal")
}

fn has_record_of_type(wal: &WalManager, record_type: nodedb_wal::record::RecordType) -> bool {
    wal.sync().expect("sync wal");
    wal.replay().expect("read wal").into_iter().any(|r| {
        nodedb_wal::record::RecordType::from_raw(r.logical_record_type()) == Some(record_type)
    })
}

#[test]
fn ingest_appends_timeseries_batch_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
        payload: vec![1, 2, 3],
        format: "samples".to_string(),
        wal_lsn: None,
        surrogates: vec![],
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: vec![],
    });

    // No credentials => no WAL bypass; the ingest must produce a record.
    let outcome = super::super::wal_append_if_write(
        &wal,
        TenantId::new(1),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("append");
    assert!(outcome.lsn.is_some(), "Ingest must produce a durable LSN");
    assert!(has_record_of_type(
        &wal,
        nodedb_wal::record::RecordType::TimeseriesBatch
    ));
}

#[test]
fn an_ingest_record_carries_the_instant_its_untimed_rows_take() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
        payload: b"metrics value=1".to_vec(),
        format: "ilp".to_string(),
        wal_lsn: None,
        surrogates: vec![],
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: vec![],
    });

    let outcome = super::super::wal_append(super::super::WalAppendRequest {
        wal: wal.appender(NO_APPLY_KEY),
        event_source: crate::event::EventSource::User,
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan: &plan,
        credentials: None,
        now_override: Some(1_700_000_000_123),
    })
    .expect("append");

    assert_eq!(outcome.resolved_now_ms, Some(1_700_000_000_123));
    wal.sync().expect("sync wal");
    let record = wal
        .replay()
        .expect("read wal")
        .into_iter()
        .find(|r| {
            nodedb_wal::record::RecordType::from_raw(r.logical_record_type())
                == Some(nodedb_wal::record::RecordType::TimeseriesBatch)
        })
        .expect("ingest record");
    let decoded = crate::wal::decode_batch_record(&record.payload).expect("decode");
    assert_eq!(decoded.default_timestamp_ms, Some(1_700_000_000_123));
    assert_eq!(decoded.format.as_deref(), Some("ilp"));
    assert_eq!(
        decoded.rls_write_check,
        nodedb_types::RlsWriteCheck::pending_injection()
    );
}

/// A `wal=false` ingest appends no batch record. Under a proposal's apply
/// key it appends a `ProposalApplied` marker instead and returns the
/// marker's LSN as the write's LSN, so the funnel's durability barrier,
/// which waits on that LSN, makes the marker durable before the ack.
#[test]
fn a_wal_bypassed_ingest_under_an_apply_key_returns_its_marker_lsn() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let credentials = CredentialStore::new().expect("in-memory credential store");
    let mut collection = crate::control::security::catalog::StoredCollection::stamped_for_test(
        1, "metrics", "owner",
    );
    collection.timeseries_config = Some(r#"{"wal":"false"}"#.to_string());
    credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &collection)
        .expect("store collection");
    let plan = PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
        payload: b"metrics value=1".to_vec(),
        format: "ilp".to_string(),
        wal_lsn: None,
        surrogates: vec![],
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: vec![],
    });
    let append = |apply_key: u64| {
        super::super::wal_append(super::super::WalAppendRequest {
            wal: wal.appender(apply_key),
            event_source: crate::event::EventSource::User,
            tenant_id: TenantId::new(1),
            vshard_id: VShardId::new(0),
            database_id: DatabaseId::DEFAULT,
            plan: &plan,
            credentials: Some(&credentials),
            now_override: None,
        })
        .expect("append")
    };

    assert_eq!(
        append(NO_APPLY_KEY).lsn,
        None,
        "outside a proposal's apply nothing is appended"
    );
    let marker_lsn = append(0xAB)
        .lsn
        .expect("the marker's LSN is the write's LSN");

    wal.sync().expect("sync wal");
    let records = wal.replay().expect("read wal");
    assert_eq!(records.len(), 1, "only the marker reaches the WAL");
    assert_eq!(records[0].header.lsn, marker_lsn.as_u64());
    assert_eq!(
        nodedb_wal::record::RecordType::from_raw(records[0].logical_record_type()),
        Some(nodedb_wal::record::RecordType::ProposalApplied)
    );
    assert_eq!(records[0].apply_key(), 0xAB);
}

#[test]
fn truncate_appends_timeseries_truncate_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Timeseries(TimeseriesOp::Truncate {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
        restart_identity: false,
    });

    let outcome = super::super::wal_append_if_write(
        &wal,
        TenantId::new(1),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("append");
    assert!(outcome.lsn.is_some(), "Truncate must produce a durable LSN");
    assert!(has_record_of_type(
        &wal,
        nodedb_wal::record::RecordType::TimeseriesTruncate
    ));
}

#[test]
fn scan_appends_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Timeseries(TimeseriesOp::Scan {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
        time_range: (0, i64::MAX),
        projection: vec![],
        limit: 10,
        filters: vec![],
        sort_keys: Vec::new(),
        bucket_interval_ms: 0,
        group_by: vec![],
        aggregates: vec![],
        gap_fill: String::new(),
        computed_columns: vec![],
        rls_filters: vec![],
        system_time: Default::default(),
        valid_at_ms: None,
        having: vec![],
        tiering: None,
        output_columns: Vec::new(),
    });

    let outcome = super::super::wal_append_if_write(
        &wal,
        TenantId::new(1),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("append");
    assert!(outcome.lsn.is_none(), "Scan must produce no durable LSN");
}
