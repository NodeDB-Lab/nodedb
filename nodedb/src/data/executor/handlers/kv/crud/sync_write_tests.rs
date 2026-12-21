use nodedb_types::sync::violation::ViolationType;
use nodedb_types::sync::wire::{SyncAckResult, SyncOutcome};
use nodedb_types::{DatabaseId, RlsWriteCheck, Surrogate};

use super::*;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};

const TID: u64 = 1;

fn prov(seq: u64) -> SyncProvenance {
    SyncProvenance {
        producer_id: 7,
        epoch: 1,
        stream_id: 42,
        seq,
    }
}

fn put<'a>(value: &'a [u8]) -> KvWriteParams<'a> {
    put_checked(value, &RlsWriteCheck::NoPolicyApplies)
}

fn put_checked<'a>(value: &'a [u8], rls_write_check: &'a RlsWriteCheck) -> KvWriteParams<'a> {
    KvWriteParams {
        did: DatabaseId::DEFAULT.as_u64(),
        tid: TID,
        collection: "cfg",
        key: b"k1",
        value,
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check,
        returning: None,
        rls_filters: &[],
    }
}

fn applied_seq(response: &Response) -> u64 {
    assert_eq!(response.status, Status::Ok);
    let ack: SyncAckResult = zerompk::from_msgpack(&response.payload).expect("sync ack");
    assert_eq!(ack.outcome, SyncOutcome::Ack(AckStatus::Applied));
    ack.applied_seq
}

fn hold(response: &Response) -> SyncHold {
    match response.error_code.as_deref() {
        Some(ErrorCode::SyncNotApplied { hold, .. }) => *hold,
        other => panic!("expected SyncNotApplied, got {other:?}"),
    }
}

fn stored(core: &CoreLoop) -> Option<Vec<u8>> {
    core.kv_engine.get(
        DatabaseId::DEFAULT.as_u64(),
        TID,
        "cfg",
        b"k1",
        crate::engine::kv::current_ms(),
    )
}

#[test]
fn a_frame_applies_once_and_its_resend_is_a_duplicate() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();

    let first = core.execute_kv_sync_put(&task, put(b"v1"), &prov(1));
    assert_eq!(applied_seq(&first), 1);

    let resent = core.execute_kv_sync_put(&task, put(b"v1"), &prov(1));
    assert_eq!(hold(&resent), SyncHold::Duplicate);
    assert_eq!(stored(&core).as_deref(), Some(b"v1".as_slice()));
}

#[test]
fn a_frame_past_a_gap_applies_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();

    let skipped = core.execute_kv_sync_put(&task, put(b"v1"), &prov(3));
    assert_eq!(hold(&skipped), SyncHold::Gap { expected: 1 });
    assert_eq!(stored(&core), None);
}

#[test]
fn a_pushed_delete_removes_the_key_behind_the_gate() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();
    assert_eq!(
        applied_seq(&core.execute_kv_sync_put(&task, put(b"v1"), &prov(1))),
        1
    );

    let keys = vec![b"k1".to_vec()];
    let deleted = core.execute_kv_sync_delete(
        &task,
        KvDeleteParams {
            did: DatabaseId::DEFAULT.as_u64(),
            tid: TID,
            collection: "cfg",
            keys: &keys,
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: &[],
        },
        &prov(2),
    );
    assert_eq!(applied_seq(&deleted), 2);
    assert_eq!(stored(&core), None);
}
#[test]
fn consumed_policy_refusal_admits_the_next_sequence() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();
    assert!(core.kv_sync_hold(&task, &prov(1)).is_none());
    let refused = core.response_error(
        &task,
        ErrorCode::RejectedAuthz {
            resource: "private row".into(),
        },
    );
    let refused = core.kv_sync_outcome_for(&task, refused, "cfg", &prov(1));
    assert!(
        matches!(refused.error_code.as_deref(), Some(ErrorCode::SyncRejected {
        applied_seq: 1, provenance, ..
    }) if provenance == &prov(1))
    );
    assert_eq!(stored(&core), None);
    let next = core.execute_kv_sync_put(&task, put(b"allowed"), &prov(2));
    assert_eq!(applied_seq(&next), 2);
    assert_eq!(stored(&core).as_deref(), Some(b"allowed".as_slice()));
}

#[test]
fn oversized_row_rejects_terminally_and_transient_errors_do_not_consume_seq() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();

    let oversized = vec![b'x'; nodedb_types::MAX_ROW_IMAGE_BYTES + 1];
    let refused = core.execute_kv_sync_put(&task, put(&oversized), &prov(1));
    assert!(
        matches!(
            refused.error_code.as_deref(),
            Some(ErrorCode::SyncRejected {
                violation: ViolationType::ConstraintViolation { .. },
                applied_seq: 1,
                ..
            })
        ),
        "{:?}",
        refused.error_code
    );
    assert_eq!(core.sync_hwm_value(7, 42), 1);

    for code in [
        ErrorCode::ResourcesExhausted,
        ErrorCode::Internal {
            detail: "KV memory budget exceeded, retry later".into(),
        },
    ] {
        let err = core.response_error(&task, code);
        let out = core.kv_sync_outcome_for(&task, err, "cfg", &prov(2));
        assert!(!matches!(
            out.error_code.as_deref(),
            Some(ErrorCode::SyncRejected { .. })
        ));
        assert_eq!(core.sync_hwm_value(7, 42), 1);
    }

    let zero_prov = SyncProvenance::default();
    let zero_refused = core.execute_kv_sync_put(&task, put(&oversized), &zero_prov);
    assert!(matches!(
        zero_refused.error_code.as_deref(),
        Some(ErrorCode::ProgramLimitExceeded { .. })
    ));
}

#[test]
fn sync_put_blocks_owner_takeover_without_overwriting_existing_row() {
    use crate::bridge::scan_filter::{FilterOp, ScanFilter};
    use nodedb_types::Value;

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();
    let doc = |owner: &str| {
        nodedb_types::value_to_msgpack(&Value::Object(std::collections::HashMap::from([(
            "owner".to_string(),
            Value::String(owner.into()),
        )])))
        .expect("msgpack")
    };
    let alice_doc = doc("alice");
    assert_eq!(
        applied_seq(&core.execute_kv_sync_put(&task, put(&alice_doc), &prov(1))),
        1
    );

    let bob_check = RlsWriteCheck::Predicate(
        zerompk::to_msgpack_vec(&vec![ScanFilter {
            field: "owner".into(),
            op: FilterOp::Eq,
            value: Value::String("bob".into()),
            clauses: Vec::new(),
            expr: None,
        }])
        .expect("predicate"),
    );
    let hijack = doc("bob");
    let refused = core.execute_kv_sync_put(&task, put_checked(&hijack, &bob_check), &prov(2));
    assert!(
        matches!(
            refused.error_code.as_deref(),
            Some(ErrorCode::SyncRejected {
                applied_seq: 2,
                violation: ViolationType::RlsPolicyViolation { .. },
                ..
            })
        ),
        "sync takeover must fail with SyncRejected(RlsPolicyViolation): {:?}",
        refused.error_code
    );
    assert_eq!(stored(&core).as_deref(), Some(alice_doc.as_slice()));
}
