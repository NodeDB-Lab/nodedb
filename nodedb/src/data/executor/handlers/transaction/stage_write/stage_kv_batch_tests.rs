use std::time::{Duration, Instant};

use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};
use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate};

use super::*;
use crate::bridge::envelope::{Admission, ExemptReason, Priority, Request, Status};
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::types::*;

fn make_task() -> ExecutionTask {
    let plan = PhysicalPlan::Document(DocumentOp::PointGet {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "x"),
        document_id: "y".into(),
        surrogate: None,
        pk_bytes: Vec::new(),
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        include_version: false,
    });

    ExecutionTask::new(Request {
        request_id: RequestId::new(1),
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(0),
        stream: crate::bridge::envelope::RequestStream::Internal,
        plan,
        deadline: Instant::now() + Duration::from_secs(5),
        priority: Priority::Normal,
        trace_id: TraceId::ZERO,
        consistency: ReadConsistency::Strong,
        idempotency_key: None,
        event_source: crate::event::EventSource::User,
        user_roles: Vec::new(),
        user_id: None,
        statement_digest: None,
        txn_id: None,
        wal_lsn: None,
        resolved_now_ms: None,
        commit_hlc: None,
        system_ordinal: None,
        config_pins: None,
        admission: Admission::Exempt(ExemptReason::Read),
    })
}

#[test]
fn staged_update_if_present_replies_with_the_affected_key() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let task = make_task();
    let entries = vec![(b"absent".to_vec(), b"v".to_vec())];
    let surrogates = [Surrogate::new(1)];
    let resp = core.stage_kv_batch_put(
        &task,
        StageKvBatch {
            tid: 1,
            txn_id: TxnId::new(1),
            collection: "cache",
            entries: &entries,
            surrogates: &surrogates,
            entry_ttls_ms: &[],
            intent: &KvBatchIntent::UpdateIfPresent,
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            declared: &[],
        },
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    let payload = resp.payload.as_bytes();
    assert!(nodedb_query::msgpack_scan::extract_field(payload, 0, "affected").is_some());
    assert!(nodedb_query::msgpack_scan::extract_field(payload, 0, "inserted").is_none());
}

#[test]
fn carry_absolute_expiry_installs_exact_instant_and_stores_zero_as_permanent() {
    use crate::data::executor::handlers::transaction::stage_write::kv_row_identity;
    use crate::engine::kv::KvPutParams;

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let task = make_task();
    let did = DatabaseId::DEFAULT.as_u64();
    let tid = 1u64;
    let coll_key = (DatabaseId::DEFAULT, TenantId::new(tid), "dst".to_string());

    // Seed an existing timed destination row expiring at 2_500_000.
    core.epoch_system_ms = Some(2_000_000);
    core.kv_engine
        .put(KvPutParams {
            database_id: did,
            tenant_id: tid,
            collection: "dst",
            key: b"keep_dest_ttl",
            value: b"old",
            ttl_ms: 500_000,
            now_ms: 2_000_000,
            surrogate: Surrogate::new(10),
        })
        .expect("seed dest");

    // 1. Timed source (exact absolute expire_at_ms = 2_123_456) installs verbatim
    //    regardless of epoch_system_ms (zero drift).
    let txn_timed = TxnId::new(10);
    let entries_timed = vec![(b"timed_item".to_vec(), b"val".to_vec())];
    let surrogates_timed = [Surrogate::new(11)];
    let resp = core.stage_kv_batch_put(
        &task,
        StageKvBatch {
            tid,
            txn_id: txn_timed,
            collection: "dst",
            entries: &entries_timed,
            surrogates: &surrogates_timed,
            entry_ttls_ms: &[2_123_456],
            intent: &KvBatchIntent::CarryAbsoluteExpiry,
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            declared: &[],
        },
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    let overlay = core.txn_overlays.get(&txn_timed).expect("overlay");
    assert_eq!(
        overlay
            .get_ttl_by_doc_id(&coll_key, &kv_row_identity(b"timed_item"))
            .expect("ttl"),
        Some(StagedTtl::ExpireAt(2_123_456)),
        "absolute expiry must be staged verbatim without adding epoch_system_ms"
    );

    // 2. Permanent source (entry_ttls_ms = [0]) over a timed destination:
    //    the destination becomes permanent.
    let txn_untimed = TxnId::new(11);
    let entries_untimed = vec![(b"keep_dest_ttl".to_vec(), b"new_val".to_vec())];
    let surrogates_untimed = [Surrogate::new(10)];
    let resp2 = core.stage_kv_batch_put(
        &task,
        StageKvBatch {
            tid,
            txn_id: txn_untimed,
            collection: "dst",
            entries: &entries_untimed,
            surrogates: &surrogates_untimed,
            entry_ttls_ms: &[0],
            intent: &KvBatchIntent::CarryAbsoluteExpiry,
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            declared: &[],
        },
    );
    assert_eq!(resp2.status, Status::Ok, "{:?}", resp2.error_code);
    let overlay2 = core.txn_overlays.get(&txn_untimed).expect("overlay2");
    assert_eq!(
        overlay2
            .get_ttl_by_doc_id(&coll_key, &kv_row_identity(b"keep_dest_ttl"))
            .expect("ttl2"),
        None,
        "a permanent source leaves no expiry on a timed destination"
    );
}

/// The autocommit apply of a carried-expiry put stores a `0` entry with no
/// expiry, over a timed row too.
#[test]
fn applied_carry_absolute_expiry_of_zero_clears_a_timed_row() {
    use crate::data::executor::handlers::kv::batch_put::KvBatchPutArgs;
    use crate::engine::kv::KvPutParams;

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let did = DatabaseId::DEFAULT.as_u64();
    core.kv_engine
        .put(KvPutParams {
            database_id: did,
            tenant_id: 1,
            collection: "dst",
            key: b"k",
            value: b"old",
            ttl_ms: 500_000,
            now_ms: crate::engine::kv::current_ms(),
            surrogate: Surrogate::new(10),
        })
        .expect("seed dest");

    let entries = vec![(b"k".to_vec(), b"new".to_vec())];
    let surrogates = [Surrogate::new(10)];
    let resp = core.execute_kv_batch_put(
        &make_task(),
        KvBatchPutArgs {
            did,
            tid: 1,
            collection: "dst",
            entries: &entries,
            entry_ttls_ms: &[0],
            intent: &KvBatchIntent::CarryAbsoluteExpiry,
            surrogates: &surrogates,
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: &[],
            declared: &[],
        },
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    assert_eq!(core.kv_engine.stored_expiry_ms(did, 1, "dst", b"k"), 0);
}
