use std::sync::{Arc, Mutex};

use loro::LoroValue;
use nodedb_crdt::state::CrdtState;

use super::*;
use crate::bridge::dispatch::{BridgeResponse, CoreChannelDataSide, Dispatcher};
use crate::bridge::envelope::{Response, Status};
use crate::types::Lsn;
use crate::wal::WalManager;

#[test]
fn restore_keywords_after_unicode_values_preserve_original_offsets() {
    let (collection, checkpoint, doc_id) =
        parse_restore("RESTORE recordsﬀﬀ SET VERSION = 'versionﬀﬀ' WHERE id = 'doc-1'")
            .expect("restore statement should parse");
    assert_eq!(collection, "recordsﬀﬀ");
    assert_eq!(checkpoint, "versionﬀﬀ");
    assert_eq!(doc_id, "doc-1");
}

/// Build a `SharedState` with a real single-node `WalManager` and no Raft
/// proposer configured, so `persist_restore_delta` takes the WAL-append
/// fallback branch. The returned `TempDir` must outlive the state.
async fn test_state() -> (Arc<SharedState>, CoreChannelDataSide, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open wal"));
    let (dispatcher, mut data_sides) = Dispatcher::new(1, 64);
    let side = data_sides.pop().expect("one data side");
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    (state, side, dir)
}

/// What the restore core expects and what it saw.
#[derive(Clone)]
struct RestoreCore {
    digest: [u8; 32],
    delta: Vec<u8>,
    seen: Arc<Mutex<Vec<&'static str>>>,
}

impl RestoreCore {
    fn seen(&self) -> Vec<&'static str> {
        self.seen.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }
}

/// A Data Plane core for a one-node cluster that answers the restore
/// admission: the generate returns `delta`, the preview returns a result
/// with `digest`, and the fenced apply answers `Ok`. It answers
/// every other request, the cluster's Raft applies included, with `Ok`.
/// It records each restore step it sees, marking a step whose delta or
/// digest differs from the expected one.
async fn answer_restore_admission(
    core: RestoreCore,
    state: Arc<SharedState>,
    mut side: CoreChannelDataSide,
) {
    let preview = zerompk::to_msgpack_vec(&nodedb_types::CrdtPreviewResult {
        post_image_msgpack: vec![0xc0],
        pre_image_msgpack: vec![0xc0],
        imported_ops: 1,
        trimmed_ops: 0,
        frontier_digest: core.digest,
    })
    .expect("preview payload");
    loop {
        while let Ok(request) = side.request_rx.try_pop() {
            let request = request.inner;
            let request_id = request.request_id;
            let (step, payload) = match request.plan {
                PhysicalPlan::Crdt(CrdtOp::RestoreToVersion { .. }) => {
                    (Some("generate"), core.delta.clone())
                }
                PhysicalPlan::Crdt(CrdtOp::PreviewApply { delta, .. }) => {
                    let step = if delta == core.delta {
                        "preview"
                    } else {
                        "preview: wrong delta"
                    };
                    (Some(step), preview.clone())
                }
                PhysicalPlan::Crdt(CrdtOp::Apply {
                    delta,
                    expected_frontier_digest,
                    ..
                }) => {
                    let step =
                        if delta == core.delta && expected_frontier_digest == Some(core.digest) {
                            "apply"
                        } else {
                            "apply: wrong delta or digest"
                        };
                    (Some(step), Vec::new())
                }
                _ => (None, Vec::new()),
            };
            if let Some(step) = step {
                core.seen
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .push(step);
            }
            side.response_tx
                .try_push(BridgeResponse {
                    inner: Response {
                        request_id,
                        status: Status::Ok,
                        attempt: 1,
                        partial: false,
                        payload: payload.into(),
                        watermark_lsn: Lsn::ZERO,
                        error_code: None,
                        stage_vote: None,
                        read_vshards: crate::types::ReadShards::new(),
                        write_set: Vec::new(),
                        read_surrogates: None,
                    },
                })
                .expect("response queue capacity");
        }
        state.poll_and_route_responses();
        tokio::task::yield_now().await;
    }
}

/// Generates the same read-only forward delta as `CrdtOp::RestoreToVersion`:
/// upsert "v1", capture its version, upsert "v2", then preview restoration
/// back to the "v1" version.
///
/// Returns the pre-restore snapshot alongside the delta. A forward delta is
/// exported relative to a version vector, so it only carries the ops after
/// that point and is meaningful solely to a peer already holding everything
/// before it — which is what replay reconstructs by importing every
/// `CrdtDelta` record in order.
fn real_restore_delta() -> (Vec<u8>, Vec<u8>) {
    let engine = CrdtState::new(1).expect("crdt state");
    engine
        .upsert("notes", "doc1", &[("body", LoroValue::String("v1".into()))])
        .expect("upsert v1");
    let vv1 = engine.oplog_version_vector();
    engine
        .upsert("notes", "doc1", &[("body", LoroValue::String("v2".into()))])
        .expect("upsert v2");
    let pre_restore = engine.export_snapshot().expect("pre-restore snapshot");
    let delta = engine
        .preview_restore_to_version("notes", "doc1", &vv1)
        .expect("restore to v1");
    (pre_restore, delta)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restore_delta_is_wal_durable_and_replays_to_post_restore_state() {
    let (pre_restore, delta) = real_restore_delta();
    assert!(
        !delta.is_empty(),
        "restoring to a genuinely different prior version must produce a non-empty forward delta"
    );

    let pre_restore_state = CrdtState::new(99).expect("pre-restore state");
    pre_restore_state
        .import(&pre_restore)
        .expect("import pre-restore state");
    let expected_frontier = nodedb_crdt::state::frontier_digest::domain_frontier_digest(
        5,
        DatabaseId::DEFAULT.as_u64(),
        "notes",
        Some(&pre_restore_state),
    );
    let core = RestoreCore {
        digest: expected_frontier,
        delta: delta.clone(),
        seen: Arc::new(Mutex::new(Vec::new())),
    };
    let serving = core.clone();
    let cluster = crate::control::cluster::test_one_node::boot_with_core(
        |_| {},
        move |state, side| tokio::spawn(answer_restore_admission(serving, state, side)),
    )
    .await;
    let state = Arc::clone(&cluster.state);
    let outcome = crate::control::crdt_admission::dispatch_crdt_restore_admitted(
        &state,
        crate::control::crdt_admission::CrdtRestoreAdmissionRequest {
            tenant_id: TenantId::new(5),
            database_id: DatabaseId::DEFAULT,
            collection: "notes",
            document_id: "doc1",
            target_version_json: "{}",
            surrogate: Surrogate(1),
            peer_id: 42,
            deadline: StatementDeadline::after(std::time::Duration::from_secs(2)),
            event_source: crate::event::EventSource::User,
            policy: &crate::control::crdt_admission::TrustedInternalCrdtPolicy,
        },
    )
    .await
    .expect("persist restore delta");
    assert_eq!(
        core.seen(),
        ["generate", "preview", "apply"],
        "restore admission must generate, preview, then apply"
    );
    assert!(outcome.is_some(), "a restore must apply its delta");

    state.wal.sync().expect("sync wal");
    let records: Vec<_> = state
        .wal
        .replay()
        .expect("replay wal")
        .into_iter()
        .filter(|record| {
            record.header.record_type == nodedb_wal::record::RecordType::CrdtDelta as u32
        })
        .collect();
    assert_eq!(
        records.len(),
        1,
        "exactly one CrdtDelta record must be appended for the restore"
    );
    let payload =
        crate::wal::CrdtDeltaWalPayload::decode(&records[0].payload).expect("decode wal payload");
    assert_eq!(payload.expected_frontier_digest, Some(expected_frontier));
    assert_eq!(
        payload.bytes, delta,
        "the WAL record must carry the exact delta bytes the restore handler produced"
    );
    assert_eq!(payload.collection, "notes");

    // Replay via the same idempotent Loro import `replay_crdt_wal` performs
    // in production, and confirm the result is the POST-restore value
    // ("v1"), not the pre-restore value ("v2"). The peer is first brought up
    // to the pre-restore state, mirroring replay importing every earlier
    // delta before this one.
    let fresh = CrdtState::new(99).expect("fresh crdt state");
    fresh
        .import(&pre_restore)
        .expect("import pre-restore state");
    fresh.import(&payload.bytes).expect("import replayed delta");
    let restored = fresh
        .read_field("notes", "doc1", "body")
        .expect("row must exist after replay");
    assert_eq!(restored, LoroValue::String("v1".into()));
    drop(state);
    cluster.shutdown().await;
}

#[tokio::test]
async fn restore_to_current_version_appends_nothing() {
    let engine = CrdtState::new(1).expect("crdt state");
    engine
        .upsert("notes", "doc1", &[("body", LoroValue::String("v1".into()))])
        .expect("upsert v1");
    let current = engine.oplog_version_vector();

    // Restoring to the version the document is already at is a true
    // no-op: `restore_to_version` compares the historical projection
    // against the live row before mutating anything and short-circuits
    // with an empty delta when they already match.
    let delta = engine
        .restore_to_version("notes", "doc1", &current)
        .expect("restore to current version");
    assert!(
        delta.is_empty(),
        "restoring a document to the version it is already at must produce an empty delta"
    );

    // Mirrors `restore_version`'s `if !delta.is_empty()` gate.
    let (state, _side, _dir) = test_state().await;
    if !delta.is_empty() {
        persist_restore_delta(
            &state,
            RestoreDeltaParams {
                tenant_id: TenantId::new(6),
                database_id: DatabaseId::DEFAULT,
                collection: "notes",
                document_id: "doc1",
                surrogate: Surrogate(1),
                peer_id: 42,
                delta,
            },
        )
        .await
        .expect("persist restore delta");
    }

    state.wal.sync().expect("sync wal");
    let records = state.wal.replay().expect("replay wal");
    assert!(
        records.is_empty(),
        "a no-op restore must append nothing to the WAL"
    );
}
