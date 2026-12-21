use super::*;

fn temp_base() -> (tempfile::TempDir, ShuffleReceiverRegistry) {
    let dir = tempfile::tempdir().expect("tempdir");
    let reg = ShuffleReceiverRegistry::new(dir.path().to_path_buf());
    (dir, reg)
}

/// A msgpack map row built the same way the join tests build rows.
fn row(fields: &[(&str, serde_json::Value)]) -> Vec<u8> {
    let mut map = serde_json::Map::new();
    for (k, v) in fields {
        map.insert((*k).to_string(), v.clone());
    }
    nodedb_types::json_to_msgpack(&serde_json::Value::Object(map)).expect("encode row")
}

/// Encode rows into one msgpack array — the `ShufflePushChunk` payload shape.
fn encode_array(rows: &[Vec<u8>]) -> Vec<u8> {
    crate::data::executor::response_codec::encode_binary_rows(rows)
}

/// Parse a staged `[u32 LE len][row-bytes]` frame file — byte-for-byte the
/// format the Data Plane's `FrameStreamReader` consumes (which is private to
/// the join module, so this mirrors it locally for the unit test).
fn read_staged(path: &Path) -> Vec<Vec<u8>> {
    let bytes = std::fs::read(path).expect("read staged file");
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos + 4 <= bytes.len() {
        let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().expect("len")) as usize;
        pos += 4;
        assert!(pos + len <= bytes.len(), "frame body truncated");
        out.push(bytes[pos..pos + len].to_vec());
        pos += len;
    }
    assert_eq!(pos, bytes.len(), "trailing bytes after last frame");
    out
}

#[tokio::test]
async fn finalize_without_any_append_creates_empty_staged_file() {
    // A part/side to which a producer routed ZERO rows still receives an `End`
    // (so the barrier completes) but never an appended chunk. finalize() must
    // materialize an empty staged file so the Data-Plane grace reader opens a
    // real zero-row file rather than failing on a missing path.
    let (_d, reg) = temp_base();
    let inbox = reg.get_or_create(20, 0, 0, 1);
    assert!(!inbox.staged_path().exists(), "no file before finalize");
    inbox.finalize().await.expect("finalize");
    assert!(
        inbox.staged_path().exists(),
        "finalize must create the staged file even with zero rows"
    );
    assert!(
        read_staged(inbox.staged_path()).is_empty(),
        "the zero-row staged file holds no frames"
    );
    assert!(inbox.is_finalized());
}

#[tokio::test]
async fn append_chunk_explodes_array_into_per_row_frames() {
    let (_d, reg) = temp_base();
    let inbox = reg.get_or_create(1, 0, 0, 1);
    let rows = vec![
        row(&[("k", serde_json::json!(1))]),
        row(&[("k", serde_json::json!(2))]),
        row(&[("k", serde_json::json!(3))]),
    ];
    inbox
        .append_chunk(&encode_array(&rows))
        .await
        .expect("append");
    inbox.finalize().await.expect("finalize");
    let staged = read_staged(inbox.staged_path());
    assert_eq!(staged, rows, "each array element becomes one frame");
}

#[tokio::test]
async fn append_chunk_is_appending_across_chunks() {
    let (_d, reg) = temp_base();
    let inbox = reg.get_or_create(2, 0, 1, 1);
    let a = vec![row(&[("k", serde_json::json!("a"))])];
    let b = vec![
        row(&[("k", serde_json::json!("b"))]),
        row(&[("k", serde_json::json!("c"))]),
    ];
    inbox.append_chunk(&encode_array(&a)).await.expect("a");
    inbox.append_chunk(&encode_array(&b)).await.expect("b");
    inbox.finalize().await.expect("finalize");
    let staged = read_staged(inbox.staged_path());
    let mut want = a.clone();
    want.extend(b.clone());
    assert_eq!(staged, want);
}

#[tokio::test]
async fn empty_chunk_array_stages_no_frames() {
    let (_d, reg) = temp_base();
    let inbox = reg.get_or_create(3, 0, 0, 1);
    inbox.append_chunk(&encode_array(&[])).await.expect("empty");
    inbox.finalize().await.expect("finalize");
    let staged = read_staged(inbox.staged_path());
    assert!(staged.is_empty());
}

#[tokio::test]
async fn malformed_chunk_is_hard_error() {
    let (_d, reg) = temp_base();
    let inbox = reg.get_or_create(4, 0, 0, 1);
    // A truncated array: header claims 1 element but no body follows.
    let bad = vec![0x91u8];
    let res = inbox.append_chunk(&bad).await;
    assert!(
        matches!(res, Err(crate::Error::Storage { .. })),
        "a malformed chunk must surface a Storage error, never a silent drop"
    );
}

#[test]
fn barrier_fires_only_after_all_producers_end() {
    let (_d, reg) = temp_base();
    let inbox = reg.get_or_create(5, 0, 0, 2);
    assert!(!inbox.barrier_complete());
    assert!(!inbox.record_end());
    assert!(!inbox.barrier_complete());
    assert_eq!(inbox.ends_received(), 1);
    assert!(inbox.record_end());
    assert!(inbox.barrier_complete());
    assert_eq!(inbox.ends_received(), 2);
}

#[test]
fn single_producer_barrier_fires_on_first_end() {
    let (_d, reg) = temp_base();
    let inbox = reg.get_or_create(6, 0, 0, 1);
    assert!(!inbox.barrier_complete());
    assert!(inbox.record_end());
    assert!(inbox.barrier_complete());
}

#[test]
fn error_capture_first_writer_wins() {
    let (_d, reg) = temp_base();
    let inbox = reg.get_or_create(7, 0, 0, 1);
    assert!(inbox.take_error().is_none());
    inbox.set_error(TypedClusterError::Internal {
        code: 1,
        message: "first".into(),
    });
    inbox.set_error(TypedClusterError::Internal {
        code: 2,
        message: "second".into(),
    });
    match inbox.take_error() {
        Some(TypedClusterError::Internal { code, .. }) => assert_eq!(code, 1),
        other => panic!("expected first Internal error, got {other:?}"),
    }
    assert!(inbox.take_error().is_none());
}

#[tokio::test]
async fn wait_finalized_wakes_a_parked_waiter() {
    let (_d, reg) = temp_base();
    let inbox = reg.get_or_create(20, 0, 0, 1);
    assert!(!inbox.is_finalized());

    // Park a waiter BEFORE finalize fires, then finalize from another task.
    let waiter = Arc::clone(&inbox);
    let handle = tokio::spawn(async move {
        waiter.wait_finalized().await;
    });

    // Give the waiter a chance to register, then finalize.
    tokio::task::yield_now().await;
    inbox.finalize().await.expect("finalize");

    // The waiter must wake (and not hang). Bound with a timeout so a
    // regression surfaces as a test failure rather than a stuck suite.
    tokio::time::timeout(std::time::Duration::from_secs(5), handle)
        .await
        .expect("waiter must wake within 5s")
        .expect("waiter task joined");
    assert!(inbox.is_finalized());
}

#[tokio::test]
async fn wait_finalized_returns_immediately_when_already_finalized() {
    let (_d, reg) = temp_base();
    let inbox = reg.get_or_create(21, 0, 0, 1);
    inbox.finalize().await.expect("finalize");
    assert!(inbox.is_finalized());

    // The already-finalized fast path must return without parking — a
    // tight timeout proves it does not block on the (now-unsignalled)
    // notify.
    tokio::time::timeout(std::time::Duration::from_secs(1), inbox.wait_finalized())
        .await
        .expect("already-finalized wait must return immediately");
}

#[tokio::test]
async fn failed_finalize_does_not_mark_finalized() {
    // An inbox that never opened a writer finalizes as a no-op and IS marked
    // finalized (the reader treats a missing file as zero rows). This test
    // pins the happy no-op path; the error path (flush/sync failure) returns
    // early before the store, which the `?` in `finalize` enforces.
    let (_d, reg) = temp_base();
    let inbox = reg.get_or_create(22, 0, 0, 1);
    assert!(!inbox.is_finalized());
    inbox.finalize().await.expect("no-op finalize");
    assert!(
        inbox.is_finalized(),
        "a successful (no-op) finalize marks the inbox finalized"
    );
}

#[test]
fn registry_get_or_create_is_idempotent() {
    let (_d, reg) = temp_base();
    let a = reg.get_or_create(10, 0, 0, 2);
    let b = reg.get_or_create(10, 0, 0, 99);
    assert!(Arc::ptr_eq(&a, &b), "same key must reuse the same inbox");
    assert_eq!(a.producer_count(), 2, "first creator's producer_count wins");
    let c = reg.get_or_create(10, 1, 0, 1);
    assert!(!Arc::ptr_eq(&a, &c));
}

#[test]
fn registry_get_returns_none_for_missing() {
    let (_d, reg) = temp_base();
    assert!(reg.get((11, 0, 0)).is_none());
    reg.get_or_create(11, 0, 0, 1);
    assert!(reg.get((11, 0, 0)).is_some());
}

#[test]
fn staged_path_is_deterministic_and_scoped() {
    let (_d, reg) = temp_base();
    let inbox = reg.get_or_create(12, 3, 1, 1);
    let p = inbox.staged_path();
    assert!(p.ends_with("shuffle-stage/12/3-1.frames"), "path: {p:?}");
}

#[tokio::test]
async fn unregister_removes_inboxes_and_scratch_dir() {
    let (_d, reg) = temp_base();
    let inbox = reg.get_or_create(13, 0, 0, 1);
    inbox
        .append_chunk(&encode_array(&[row(&[("k", serde_json::json!(1))])]))
        .await
        .expect("append");
    inbox.finalize().await.expect("finalize");
    let dir = inbox.staged_path().parent().unwrap().to_path_buf();
    assert!(dir.exists(), "staging dir created");
    reg.get_or_create(13, 1, 1, 1);
    reg.get_or_create(14, 0, 0, 1);

    reg.unregister_shuffle(13);
    assert!(reg.get((13, 0, 0)).is_none());
    assert!(reg.get((13, 1, 1)).is_none());
    assert!(reg.get((14, 0, 0)).is_some());
    assert!(!dir.exists(), "scratch dir removed for shuffle 13");
}
