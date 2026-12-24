use nodedb_types::Surrogate;

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::data::executor::doc_format;
use crate::data::executor::handlers::transaction::overlay::Staged;
use crate::types::DatabaseId;

use super::super::shared::test_support::{
    bulk_delete_plan, doc_value, make_task, point_insert_plan, seed_row,
};

fn kv_keys(collection: &str, keys: &[&[u8]]) -> PassiveReadKey {
    PassiveReadKey {
        engine_key: nodedb_cluster::calvin::types::EngineKeySet::Kv {
            collection: collection.to_owned(),
            keys: nodedb_cluster::calvin::types::SortedVec::new(
                keys.iter().map(|key| key.to_vec()).collect(),
            ),
        },
    }
}

fn decode_reads(response: &Response) -> Vec<(PassiveReadKeyId, Value)> {
    zerompk::from_msgpack(response.payload.as_ref()).expect("passive payload decodes")
}

/// A passive read returns each stored key-value row as its stored bytes
/// and an absent row as `Null`, and votes commit.
#[test]
fn calvin_execute_passive_reads_stored_kv_bytes_and_votes_commit() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.kv_engine
        .put(crate::engine::kv::KvPutParams {
            database_id: DatabaseId::DEFAULT.as_u64(),
            tenant_id: 1,
            collection: "items",
            key: b"alice:sword",
            value: b"stored-bytes",
            ttl_ms: 0,
            now_ms: crate::engine::kv::current_ms(),
            surrogate: Surrogate::new(5),
        })
        .expect("seed kv row");

    let task = make_task();
    let resp = core.execute_calvin_execute_passive(
        &task,
        1,
        0,
        &TenantId::new(1),
        &[kv_keys("items", &[b"alice:sword", b"bob:sword"])],
    );

    assert_eq!(resp.status, Status::Ok);
    assert_eq!(resp.stage_vote, Some(StageVote::Commit));
    let collection =
        nodedb_types::QualifiedCollection::from_stored(DatabaseId::DEFAULT, "items".to_owned())
            .unwrap();
    let reads: BTreeMap<PassiveReadKeyId, Value> = decode_reads(&resp).into_iter().collect();
    assert_eq!(
        reads.get(&PassiveReadKeyId::kv(
            collection.clone(),
            b"alice:sword".to_vec()
        )),
        Some(&Value::Bytes(b"stored-bytes".to_vec()))
    );
    assert_eq!(
        reads.get(&PassiveReadKeyId::kv_expiry(
            collection.clone(),
            b"alice:sword".to_vec()
        )),
        Some(&Value::Bytes(0u64.to_le_bytes().to_vec()))
    );
    assert_eq!(
        reads.get(&PassiveReadKeyId::kv(
            collection.clone(),
            b"bob:sword".to_vec()
        )),
        Some(&Value::Null)
    );
    assert_eq!(
        reads.get(&PassiveReadKeyId::kv_expiry(
            collection,
            b"bob:sword".to_vec()
        )),
        Some(&Value::Null)
    );
}

/// A concurrent TTL change (`EXPIRE` / `PERSIST`) with unchanged value bytes
/// changes the passive `KvExpiry` read so Calvin detects prediction drift.
#[test]
fn calvin_execute_passive_reports_changed_kv_expiry_when_value_is_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let t0 = 5_000_000u64;
    core.epoch_system_ms = Some(t0 as i64);
    core.kv_engine
        .put(crate::engine::kv::KvPutParams {
            database_id: DatabaseId::DEFAULT.as_u64(),
            tenant_id: 1,
            collection: "items",
            key: b"k1",
            value: b"same-value",
            ttl_ms: 10_000,
            now_ms: t0,
            surrogate: Surrogate::new(7),
        })
        .expect("seed timed row");

    let task = make_task();
    let resp1 = core.execute_calvin_execute_passive(
        &task,
        1,
        0,
        &TenantId::new(1),
        &[kv_keys("items", &[b"k1"])],
    );
    let collection =
        nodedb_types::QualifiedCollection::from_stored(DatabaseId::DEFAULT, "items".to_owned())
            .unwrap();
    let reads1: BTreeMap<PassiveReadKeyId, Value> = decode_reads(&resp1).into_iter().collect();
    let exp_key = PassiveReadKeyId::kv_expiry(collection.clone(), b"k1".to_vec());
    assert_eq!(
        reads1.get(&exp_key),
        Some(&Value::Bytes((t0 + 10_000).to_le_bytes().to_vec()))
    );

    // Concurrent EXPIRE updates TTL without touching value bytes.
    assert!(
        core.kv_engine
            .expire(DatabaseId::DEFAULT.as_u64(), 1, "items", b"k1", 30_000, t0)
    );
    let resp2 = core.execute_calvin_execute_passive(
        &task,
        1,
        0,
        &TenantId::new(1),
        &[kv_keys("items", &[b"k1"])],
    );
    let reads2: BTreeMap<PassiveReadKeyId, Value> = decode_reads(&resp2).into_iter().collect();
    assert_eq!(
        reads2.get(&PassiveReadKeyId::kv(collection, b"k1".to_vec())),
        Some(&Value::Bytes(b"same-value".to_vec()))
    );
    assert_eq!(
        reads2.get(&exp_key),
        Some(&Value::Bytes((t0 + 30_000).to_le_bytes().to_vec()))
    );
}

/// A passive read returns a stored document row as its stored bytes.
#[test]
fn calvin_execute_passive_reads_stored_document_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed_row(&mut core, "orders", 11);
    let stored = core
        .sparse
        .get(
            DatabaseId::DEFAULT.as_u64(),
            1,
            "orders",
            &nodedb_types::StorageKey::for_surrogate(Surrogate::new(11)),
        )
        .expect("read seeded row")
        .expect("seeded row present");

    let task = make_task();
    let keys = [PassiveReadKey {
        engine_key: nodedb_cluster::calvin::types::EngineKeySet::Document {
            collection: "orders".to_owned(),
            surrogates: nodedb_cluster::calvin::types::SortedVec::new(vec![11]),
        },
    }];
    let resp = core.execute_calvin_execute_passive(&task, 1, 0, &TenantId::new(1), &keys);

    assert_eq!(resp.status, Status::Ok);
    assert_eq!(
        decode_reads(&resp),
        vec![(
            PassiveReadKeyId::surrogate(
                nodedb_types::QualifiedCollection::from_stored(
                    DatabaseId::DEFAULT,
                    "orders".to_owned()
                )
                .unwrap(),
                11
            ),
            Value::Bytes(stored)
        )]
    );
}

/// A key set that names no readable row refuses the read, so the
/// passive participant votes abort instead of reporting a value. The
/// abort stage vote carries the error as its refusal.
#[test]
fn calvin_execute_passive_refuses_a_lock_only_key_set() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let task = make_task();
    let keys = [PassiveReadKey {
        engine_key: nodedb_cluster::calvin::types::EngineKeySet::Collection {
            collection: "orders".to_owned(),
            vshards: nodedb_cluster::calvin::types::SortedVec::new(Vec::new()),
        },
    }];
    let resp = core.execute_calvin_execute_passive(&task, 1, 0, &TenantId::new(1), &keys);

    assert_eq!(resp.status, Status::Error);
    assert_eq!(resp.stage_vote, Some(StageVote::ParticipantError));
    assert!(matches!(
        resp.error_code.as_deref(),
        Some(ErrorCode::Unsupported { .. })
    ));
}

/// The dependent-read ACTIVE path STAGES its writes (into `commit_pending` +
/// the synthetic overlay) instead of applying them to base directly, so a
/// Calvin-committed dependent-read write reaches the WAL as a redo record.
/// Staging routes it through the same resolve → redo → install the static
/// path uses.
#[test]
fn calvin_execute_active_stages_point_insert_into_overlay() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());

    let task = make_task();
    let tenant_id = TenantId::new(1);
    let plans = vec![point_insert_plan("orders", "o1", 7)];
    let ctx = CalvinExecCtx {
        epoch: 1,
        position: 0,
        epoch_system_ms: 0,
    };
    let injected = BTreeMap::new();

    let resp = core.execute_calvin_execute_active(
        &task,
        ctx,
        &tenant_id,
        &plans,
        &injected,
        CalvinSnapshot::NONE,
    );
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(resp.stage_vote, Some(StageVote::Commit));

    let vshard_id = task.request.vshard_id.as_u32();

    // STAGED, not applied: the plans are buffered for the resolve.
    assert!(
        core.calvin.commit_pending.contains_key(&(1, 0, vshard_id)),
        "active-path write must be STAGED into commit_pending, not applied directly"
    );

    // No base mutation at stage time — the row appears only after install.
    let doc_id = nodedb_types::StorageKey::for_surrogate(Surrogate::new(7));
    assert!(
        core.sparse
            .get(DatabaseId::DEFAULT.as_u64(), 1, "orders", &doc_id)
            .expect("base get")
            .is_none(),
        "staging the active-path write must NOT mutate base storage"
    );

    // The synthetic overlay holds the resolved post-image (producer side for
    // `CalvinResolve` → redo).
    let synthetic = calvin_synthetic_txn_id(1, 0, vshard_id).unwrap();
    let coll_key = (DatabaseId::DEFAULT, tenant_id, "orders".to_string());
    let expected_body = doc_format::canonicalize_document_for_storage(&doc_value("a", "1"));
    assert_eq!(
        core.staged_row(synthetic, &coll_key, 7).unwrap(),
        Some(Staged::Put(expected_body)),
        "the active Calvin write plan must be staged into the synthetic-TxnId overlay"
    );
}

/// On the data-group leader, a predicate-write plan whose carried OLLP
/// predicted set no longer matches live state returns `OllpRetryRequired`
/// and keeps nothing staged — so no stale redo is WAL-appended and the
/// coordinator can re-recon under a fresh attempt.
#[test]
fn calvin_execute_active_ollp_drift_returns_retry_and_stages_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());

    // Live match-all set is {10, 11}; the plan predicts only {10} → drift.
    seed_row(&mut core, "orders", 10);
    seed_row(&mut core, "orders", 11);

    let task = make_task();
    let tenant_id = TenantId::new(1);
    let plans = vec![bulk_delete_plan("orders", Some(vec![10]))];
    let ctx = CalvinExecCtx {
        epoch: 1,
        position: 0,
        epoch_system_ms: 0,
    };
    let injected = BTreeMap::new();

    let resp = core.execute_calvin_execute_active(
        &task,
        ctx,
        &tenant_id,
        &plans,
        &injected,
        CalvinSnapshot::NONE,
    );
    assert_eq!(resp.status, Status::Error);
    assert_eq!(
        resp.error_code.as_deref(),
        Some(&ErrorCode::OllpRetryRequired)
    );
    assert_eq!(resp.stage_vote, Some(StageVote::PredictionDrift));

    // Drift stages NOTHING — neither the raw buffer nor the overlay.
    let vshard_id = task.request.vshard_id.as_u32();
    assert!(
        !core.calvin.commit_pending.contains_key(&(1, 0, vshard_id)),
        "an OLLP-drift retry must not leave a staged commit buffer"
    );
    let synthetic = calvin_synthetic_txn_id(1, 0, vshard_id).unwrap();
    assert!(
        !core.txn_overlays.contains_key(&synthetic),
        "an OLLP-drift retry must not leave a staged overlay"
    );
}

#[test]
fn calvin_execute_active_stage_error_votes_participant_error() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let task = make_task();
    let tenant_id = TenantId::new(1);
    let epoch_outside_synthetic_range = 1_u64 << 33;
    let ctx = CalvinExecCtx {
        epoch: epoch_outside_synthetic_range,
        position: 0,
        epoch_system_ms: 0,
    };

    let resp = core.execute_calvin_execute_active(
        &task,
        ctx,
        &tenant_id,
        &[point_insert_plan("orders", "o1", 7)],
        &BTreeMap::new(),
        CalvinSnapshot::NONE,
    );

    assert_eq!(resp.status, Status::Error);
    assert_eq!(resp.stage_vote, Some(StageVote::ParticipantError));
    assert!(core.calvin.commit_pending.is_empty());
    assert!(core.txn_overlays.is_empty());
}
