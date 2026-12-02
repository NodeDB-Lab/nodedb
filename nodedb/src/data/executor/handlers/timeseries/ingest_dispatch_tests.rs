// SPDX-License-Identifier: BUSL-1.1

use nodedb_physical::physical_plan::TimeseriesSchema;
use nodedb_types::sync::violation::ViolationType;
use nodedb_types::sync::wire::{AckStatus, SyncAckResult, SyncOutcome, SyncProvenance};
use nodedb_types::{ReturningColumns, ReturningSpec, RlsWriteCheck, Value};

use super::{TimeseriesApplyMode, TimeseriesIngestExec, is_ts_tag_cardinality_refusal};
use crate::bridge::envelope::{ErrorCode, Response, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::engine::document::store::CollectionConfig;
use crate::types::{DatabaseId, TenantId};

fn prov(producer_id: u64, seq: u64) -> SyncProvenance {
    SyncProvenance {
        producer_id,
        epoch: 1,
        stream_id: 5,
        seq,
    }
}

fn ingest(
    core: &mut CoreLoop,
    collection: &str,
    payload: &[u8],
    format: &str,
    provenance: Option<&SyncProvenance>,
    returning: Option<&ReturningSpec>,
) -> Response {
    let task = make_default_task();
    core.execute_timeseries_ingest(TimeseriesIngestExec {
        task: &task,
        tid: task.request.tenant_id,
        collection,
        payload,
        format,
        wal_lsn: None,
        provenance,
        mode: TimeseriesApplyMode::Immediate,
        rls_write_check: &RlsWriteCheck::NoPolicyApplies,
        returning,
        rls_filters: &[],
    })
}

fn declare_decimal_ts(core: &mut CoreLoop, tid: TenantId, collection: &str) {
    let mut config = CollectionConfig::new(collection);
    config.timeseries = Some(Box::new(TimeseriesSchema {
        time_key: "ts".into(),
        columns: vec![
            ("ts".into(), "BIGINT TIME_KEY".into()),
            ("price".into(), "DECIMAL(10,2)".into()),
        ],
        partition_interval: "1h".into(),
        last_value_cache: false,
    }));
    core.doc_configs
        .insert((DatabaseId::DEFAULT, tid, collection.to_string()), config);
}

#[test]
fn msgpack_and_json_corrupt_or_empty_payloads_reject_terminally() {
    let empty_msgpack = nodedb_types::value_to_msgpack(&Value::Array(Vec::new())).expect("encode");
    for (format, bad) in [
        ("msgpack", &[0xff, 0x00][..]),
        ("msgpack", &empty_msgpack[..]),
        ("json", b"{not-json"),
        ("json", b"[]"),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        let refused = ingest(&mut core, "cpu", bad, format, Some(&prov(12, 1)), None);
        assert!(
            matches!(
                refused.error_code.as_deref(),
                Some(ErrorCode::SyncRejected {
                    violation: ViolationType::MalformedDelta { .. },
                    applied_seq: 1,
                    ..
                })
            ),
            "format={format}, got {:?}",
            refused.error_code
        );
        let ok = ingest(
            &mut core,
            "cpu",
            b"cpu value=1.0 1000000\n",
            "ilp",
            Some(&prov(12, 2)),
            None,
        );
        assert_eq!(ok.status, Status::Ok, "{:?}", ok.error_code);
        let ack: SyncAckResult = zerompk::from_msgpack(&ok.payload).expect("ack");
        assert_eq!(ack.outcome, SyncOutcome::Ack(AckStatus::Applied));
        assert_eq!(ack.applied_seq, 2);
    }
}

#[test]
fn declared_decimal_mismatch_rejects_without_creating_memtable() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();
    declare_decimal_ts(&mut core, task.request.tenant_id, "ticks");

    let bad = b"ticks price=\"not-a-decimal\" 1000000\n";
    let refused = ingest(&mut core, "ticks", bad, "ilp", Some(&prov(12, 1)), None);
    assert!(
        matches!(
            refused.error_code.as_deref(),
            Some(ErrorCode::SyncRejected {
                violation: ViolationType::SchemaViolation { .. },
                applied_seq: 1,
                ..
            })
        ),
        "{:?}",
        refused.error_code
    );
    let key = (
        task.request.database_id,
        task.request.tenant_id,
        "ticks".to_string(),
    );
    assert!(!core.columnar_memtables.contains_key(&key));

    let good = b"ticks price=\"12.34\" 2000000\n";
    let ok = ingest(&mut core, "ticks", good, "ilp", Some(&prov(12, 2)), None);
    assert_eq!(ok.status, Status::Ok, "{:?}", ok.error_code);
    assert_eq!(core.columnar_memtables[&key].row_count(), 1);
}

#[test]
fn tag_cardinality_and_producer_zero_remain_non_terminal() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    core.ts_tuning.max_tag_cardinality = 1;
    let returning = ReturningSpec {
        columns: ReturningColumns::Star,
        precommit: None,
    };
    let too_many_tags = b"cpu,host=a v=1.0 1000000\ncpu,host=b v=2.0 2000000\n";
    let ceiling_err = ingest(
        &mut core,
        "cpu",
        too_many_tags,
        "ilp",
        Some(&prov(12, 1)),
        Some(&returning),
    );
    assert!(
        matches!(
            ceiling_err.error_code.as_deref(),
            Some(code @ ErrorCode::RejectedPrevalidation { .. }) if is_ts_tag_cardinality_refusal(code)
        ),
        "{:?}",
        ceiling_err.error_code
    );
    assert_eq!(core.sync_hwm_value(12, 5), 0);

    assert!(!is_ts_tag_cardinality_refusal(
        &ErrorCode::RejectedPrevalidation {
            reason: "bad ilp".into()
        }
    ));

    let zero_corrupt = ingest(
        &mut core,
        "cpu",
        &[0xff],
        "msgpack",
        Some(&prov(0, 1)),
        None,
    );
    assert!(matches!(
        zero_corrupt.error_code.as_deref(),
        Some(ErrorCode::Internal { .. })
    ));
    let zero_ilp = ingest(&mut core, "cpu", b"bad-ilp", "ilp", Some(&prov(0, 1)), None);
    assert!(matches!(
        zero_ilp.error_code.as_deref(),
        Some(ErrorCode::RejectedPrevalidation { .. })
    ));
}
