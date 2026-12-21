use std::sync::Arc;

use nodedb_physical::physical_plan::{DeclaredColumn, KvDeclaredColumns, KvOp};
use nodedb_types::sync::violation::ViolationType;
use nodedb_types::sync::wire::{AckStatus, SyncAckResult, SyncOutcome, SyncProvenance};
use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate, Value};

use crate::bridge::envelope::{ErrorCode, Status, SyncHold};
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};

fn prov(producer_id: u64, seq: u64) -> SyncProvenance {
    SyncProvenance {
        producer_id,
        epoch: 1,
        stream_id: 9,
        seq,
    }
}

fn sync_put(n: i64, surrogate: Surrogate, provenance: Option<SyncProvenance>) -> KvOp {
    let col = DeclaredColumn::from_declared("n", "SMALLINT").expect("smallint column");
    let row = Value::Object(std::collections::HashMap::from([
        ("key".into(), Value::String("k".into())),
        ("n".into(), Value::Integer(n)),
    ]));
    KvOp::Put {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cfg"),
        declared_columns: KvDeclaredColumns::Resolved(Arc::new(vec![col])),
        key: b"k".to_vec(),
        value: nodedb_types::value_to_msgpack(&row).expect("encode row"),
        ttl_ms: 0,
        surrogate,
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance,
    }
}

#[test]
fn sync_put_holds_duplicates_before_coercion_and_rejects_bad_coercion_terminally() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();

    let bad = sync_put(40_000, Surrogate::new(1), Some(prov(7, 1)));
    let r1 = core.dispatch_kv(&task, DatabaseId::DEFAULT.as_u64(), 1, &bad);
    assert!(
        matches!(
            r1.error_code.as_deref(),
            Some(ErrorCode::SyncRejected {
                violation: ViolationType::SchemaViolation { .. },
                applied_seq: 1,
                ..
            })
        ),
        "{:?}",
        r1.error_code
    );

    let resent_bad = sync_put(40_000, Surrogate::ZERO, Some(prov(7, 1)));
    let r_dup = core.dispatch_kv(&task, DatabaseId::DEFAULT.as_u64(), 1, &resent_bad);
    assert!(
        matches!(
            r_dup.error_code.as_deref(),
            Some(ErrorCode::SyncNotApplied {
                hold: SyncHold::Duplicate,
                applied_seq: 1,
            })
        ),
        "{:?}",
        r_dup.error_code
    );

    let good = sync_put(7, Surrogate::new(2), Some(prov(7, 2)));
    let r2 = core.dispatch_kv(&task, DatabaseId::DEFAULT.as_u64(), 1, &good);
    assert_eq!(r2.status, Status::Ok, "{:?}", r2.error_code);
    let ack: SyncAckResult = zerompk::from_msgpack(&r2.payload).expect("ack");
    assert_eq!(ack.outcome, SyncOutcome::Ack(AckStatus::Applied));
    assert_eq!(ack.applied_seq, 2);

    let unbound = sync_put(7, Surrogate::ZERO, Some(prov(7, 3)));
    let r3 = core.dispatch_kv(&task, DatabaseId::DEFAULT.as_u64(), 1, &unbound);
    assert!(matches!(
        r3.error_code.as_deref(),
        Some(ErrorCode::SyncRejected {
            violation: ViolationType::SchemaViolation { .. },
            applied_seq: 3,
            ..
        })
    ));

    let zero_bad = sync_put(40_000, Surrogate::new(3), Some(prov(0, 1)));
    let r_zero = core.dispatch_kv(&task, DatabaseId::DEFAULT.as_u64(), 1, &zero_bad);
    assert!(matches!(
        r_zero.error_code.as_deref(),
        Some(ErrorCode::NumericValueOutOfRange { .. })
    ));
}
