// SPDX-License-Identifier: BUSL-1.1

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::event::cdc::CdcEvent;
use crate::event::cdc::stream_def::RetentionConfig;
use crate::wal::WalManager;

fn make_state() -> (tempfile::TempDir, std::sync::Arc<SharedState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = std::sync::Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("wal"),
    );
    let (dispatcher, _sides) = Dispatcher::new(1, 16);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    (dir, state)
}

fn sample_event(partition: u32, epoch: u64, index: u64, sequence: u64) -> CdcEvent {
    CdcEvent {
        sequence,
        partition,
        collection: "orders".into(),
        op: "INSERT".into(),
        row_id: format!("r-{index}-{sequence}"),
        event_time: 1_000,
        lsn: index,
        index,
        epoch,
        database_id: DatabaseId::DEFAULT,
        tenant_id: 1,
        new_value: None,
        old_value: None,
        new_value_mp: Default::default(),
        old_value_mp: Default::default(),
        schema_version: 0,
        field_diffs: None,
        system_time_ms: None,
        valid_time_ms: None,
        source: crate::event::EventSource::User,
    }
}

#[test]
fn validate_commit_offset_enforces_partition_existence_tail_and_regression() {
    let (_dir, state) = make_state();
    let db = DatabaseId::DEFAULT;
    let tenant = 1u64;
    let stream = "orders_stream";
    let group = "analytics";

    // Empty stream with no buffer rejects any partition.
    let err = validate_commit_offset(&state, db, tenant, stream, group, 0, CdcOffset::new(1, 0))
        .expect_err("empty stream must reject");
    assert_eq!(err.sqlstate, "22023");

    let buf = state
        .cdc_router
        .ensure_buffer(db, tenant, stream, &RetentionConfig::default());
    buf.push(sample_event(0, 1, 10, 2));

    // Exact tail succeeds.
    assert!(
        validate_commit_offset(
            &state,
            db,
            tenant,
            stream,
            group,
            0,
            CdcOffset::at(1, 10, 2)
        )
        .is_ok()
    );

    // Past-tail sequence, index, and epoch all fail with 22023.
    for past in [
        CdcOffset::at(1, 10, 3),
        CdcOffset::at(1, 11, 0),
        CdcOffset::at(2, 1, 0),
    ] {
        let err = validate_commit_offset(&state, db, tenant, stream, group, 0, past)
            .expect_err("past tail must fail");
        assert_eq!(err.sqlstate, "22023");
    }

    // Nonexistent partition fails with 22023.
    let err = validate_commit_offset(
        &state,
        db,
        tenant,
        stream,
        group,
        7,
        CdcOffset::at(1, 10, 2),
    )
    .expect_err("nonexistent partition must fail");
    assert_eq!(err.sqlstate, "22023");

    // Regression below current committed offset still fails with 22023.
    state
        .offset_store
        .commit_offset(db, tenant, stream, group, 0, CdcOffset::at(1, 10, 2))
        .expect("commit");
    let err = validate_commit_offset(
        &state,
        db,
        tenant,
        stream,
        group,
        0,
        CdcOffset::at(1, 10, 1),
    )
    .expect_err("regression must fail");
    assert_eq!(err.sqlstate, "22023");
}
