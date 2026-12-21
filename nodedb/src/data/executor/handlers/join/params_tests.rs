use super::*;

// A row containing a msgpack map `{"score": N}` — encoded via json_to_msgpack
// so the byte layout matches what msgpack_scan::extract_field (used inside
// matches_binary) expects: standard fixmap/map16/map32 headers, fixstr keys.
fn row_with_score(score: i64) -> Vec<u8> {
    nodedb_types::json_to_msgpack(&serde_json::json!({"score": score})).expect("encode test row")
}

/// A valid msgpack-encoded `Vec<ScanFilter>` that keeps rows whose `score`
/// field equals `99`.
fn encode_eq99_filter() -> Vec<u8> {
    use crate::bridge::scan_filter::{FilterOp, ScanFilter};

    let filters = vec![ScanFilter {
        field: "score".into(),
        op: FilterOp::Eq,
        value: nodedb_types::Value::Integer(99),
        clauses: Vec::new(),
        expr: None,
    }];
    zerompk::to_msgpack_vec(&filters).expect("encode filters")
}

// ── Core behaviour ────────────────────────────────────────────────────────

/// Empty `post_filter_bytes` → `Ok(())` no-op: results unchanged.
#[test]
fn empty_post_filter_bytes_is_noop() {
    let task = make_dummy_task();
    let params = JoinParams {
        task: &task,
        on: &[],
        join_type: "inner",
        limit: usize::MAX,
        projection: &[],
        computed_projection_bytes: &[],
        join_filter_bytes: &[],
        post_filter_bytes: &[],
    };
    let mut results = vec![vec![1u8, 2, 3], vec![4u8, 5, 6]];
    assert!(
        params
            .filter_and_project(&mut results, &nodedb_crs::CrsContext::builtin_only())
            .is_ok()
    );
    // Results are untouched.
    assert_eq!(results.len(), 2);
}

/// Non-empty but corrupt `post_filter_bytes` → `Err`, results NOT silently
/// left unfiltered. This is the anti-pattern the fix addresses.
#[test]
fn corrupt_post_filter_bytes_returns_err_not_silent_noop() {
    let task = make_dummy_task();
    let corrupt: &[u8] = b"\xff\xfe\xfd this is not valid msgpack \x00";
    let params = JoinParams {
        task: &task,
        on: &[],
        join_type: "inner",
        limit: usize::MAX,
        projection: &[],
        computed_projection_bytes: &[],
        join_filter_bytes: &[],
        post_filter_bytes: corrupt,
    };
    let mut results = vec![vec![0u8; 8]]; // would be "leaked" under the old code
    let err = params.filter_and_project(&mut results, &nodedb_crs::CrsContext::builtin_only());
    assert!(
        err.is_err(),
        "corrupt post-filter bytes must return Err, not silently skip the filter"
    );
    // Verify the error identifies the decode failure.
    let msg = err.unwrap_err().to_string();
    assert!(
        msg.contains("decode join post-filters") || msg.contains("serialization"),
        "error message should identify the decode failure, got: {msg}"
    );
}

/// Valid encoded filters → matching rows retained, non-matching rows dropped
/// (happy path unchanged).
#[test]
fn valid_post_filter_retains_matching_rows() {
    let task = make_dummy_task();
    let filter_bytes = encode_eq99_filter();
    let params = JoinParams {
        task: &task,
        on: &[],
        join_type: "inner",
        limit: usize::MAX,
        projection: &[],
        computed_projection_bytes: &[],
        join_filter_bytes: &[],
        post_filter_bytes: &filter_bytes,
    };
    let mut results = vec![
        row_with_score(99), // should be kept
        row_with_score(42), // should be dropped
        row_with_score(99), // should be kept
    ];
    assert!(
        params
            .filter_and_project(&mut results, &nodedb_crs::CrsContext::builtin_only())
            .is_ok()
    );
    assert_eq!(
        results.len(),
        2,
        "only the two score=99 rows should survive the filter"
    );
}
