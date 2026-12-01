// SPDX-License-Identifier: BUSL-1.1

use std::sync::Arc;

use nodedb_types::TenantId;

use super::*;
use crate::data::executor::handlers::spill::{SpillError, SpillQuotaTracker};

/// A side of a join: `(doc_id, raw msgpack bytes)` pairs.
pub(super) type DocSet = Vec<(String, Vec<u8>)>;

/// Build a msgpack map fixture via the same helper the other join tests use
/// (`nodedb_types::json_to_msgpack`), NOT serde_json directly.
pub(super) fn msgpack_row(fields: &[(&str, serde_json::Value)]) -> Vec<u8> {
    let mut map = serde_json::Map::new();
    for (k, v) in fields {
        map.insert((*k).to_string(), v.clone());
    }
    nodedb_types::json_to_msgpack(&serde_json::Value::Object(map)).unwrap()
}

/// Sort a result set so it can be compared as a MULTISET (duplicates
/// preserved, order irrelevant).
pub(super) fn as_multiset(mut rows: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
    rows.sort();
    rows
}

/// Single-key fixtures: matches, non-matches, DUPLICATE keys (count must be
/// preserved), and a row MISSING the key field on each side.
pub(super) fn single_key_fixtures() -> (DocSet, DocSet) {
    let build = vec![
        (
            "b1".into(),
            msgpack_row(&[("k", serde_json::json!(1)), ("rv", serde_json::json!("r1"))]),
        ),
        (
            "b2".into(),
            msgpack_row(&[
                ("k", serde_json::json!(1)),
                ("rv", serde_json::json!("r1dup")),
            ]),
        ), // dup key 1
        (
            "b3".into(),
            msgpack_row(&[("k", serde_json::json!(2)), ("rv", serde_json::json!("r2"))]),
        ),
        (
            "b4".into(),
            msgpack_row(&[("k", serde_json::json!(9)), ("rv", serde_json::json!("r9"))]),
        ), // no match
        (
            "b5".into(),
            msgpack_row(&[("rv", serde_json::json!("r-nokey"))]),
        ), // missing key
    ];
    let probe = vec![
        (
            "p1".into(),
            msgpack_row(&[("k", serde_json::json!(1)), ("lv", serde_json::json!("l1"))]),
        ),
        (
            "p2".into(),
            msgpack_row(&[
                ("k", serde_json::json!(1)),
                ("lv", serde_json::json!("l1dup")),
            ]),
        ), // dup key 1
        (
            "p3".into(),
            msgpack_row(&[("k", serde_json::json!(2)), ("lv", serde_json::json!("l2"))]),
        ),
        (
            "p4".into(),
            msgpack_row(&[("k", serde_json::json!(7)), ("lv", serde_json::json!("l7"))]),
        ), // no match
        (
            "p5".into(),
            msgpack_row(&[("lv", serde_json::json!("l-nokey"))]),
        ), // missing key
    ];
    (build, probe)
}

pub(super) const ALL_JOIN_TYPES: [&str; 7] =
    ["inner", "left", "right", "full", "semi", "anti", "cross"];

/// Drive a `PartitionedSpiller` end to end for one join, returning its
/// output. Each side's rows are fed one at a time via push_*.
pub(super) fn run_spiller(
    build: &[(String, Vec<u8>)],
    probe: &[(String, Vec<u8>)],
    partitions: usize,
    per_partition_budget: usize,
    materialize_cap: usize,
    spill_dir: PathBuf,
    spec: &GraceSpec,
) -> Vec<Vec<u8>> {
    let tracker = Arc::new(SpillQuotaTracker::new(0, None));
    let mut spiller = PartitionedSpiller::new(
        spec,
        partitions,
        per_partition_budget,
        materialize_cap,
        spill_dir,
        tracker.lease(TenantId::new(1), true),
    );
    for (_, v) in build {
        spiller.push_build(v).unwrap();
    }
    for (_, v) in probe {
        spiller.push_probe(v).unwrap();
    }
    let no_deadline = DeadlineCheck::none();
    let res = spiller.finish_and_probe(None, &no_deadline).unwrap();
    assert_eq!(tracker.active_bytes(TenantId::new(1)), 0);
    res
}

/// Like [`run_spiller`] but returns the raw `Result` so tests can assert the
/// depth-cap error path without unwrapping.
pub(super) fn run_spiller_result(
    build: &[(String, Vec<u8>)],
    probe: &[(String, Vec<u8>)],
    partitions: usize,
    per_partition_budget: usize,
    materialize_cap: usize,
    spill_dir: PathBuf,
    spec: &GraceSpec,
) -> crate::Result<Vec<Vec<u8>>> {
    let tracker = Arc::new(SpillQuotaTracker::new(0, None));
    let mut spiller = PartitionedSpiller::new(
        spec,
        partitions,
        per_partition_budget,
        materialize_cap,
        spill_dir,
        tracker.lease(TenantId::new(1), true),
    );
    for (_, v) in build {
        spiller.push_build(v)?;
    }
    for (_, v) in probe {
        spiller.push_probe(v)?;
    }
    let no_deadline = DeadlineCheck::none();
    spiller.finish_and_probe(None, &no_deadline)
}

#[test]
fn grace_spill_enforces_tenant_quota_and_releases_on_drop() {
    let tid = TenantId::new(42);
    let tracker = Arc::new(SpillQuotaTracker::new(64, None));
    let build_keys = ["k"];
    let probe_keys = ["k"];
    let spec = GraceSpec {
        build_keys: &build_keys,
        probe_keys: &probe_keys,
        join_type: "inner",
        limit: usize::MAX,
        probe_collection: "l",
        index_collection: "r",
        emit_unmatched_right: false,
    };
    let dir = tempfile::tempdir().unwrap();
    let mut spiller = PartitionedSpiller::new(
        &spec,
        1,
        1,
        1024,
        dir.path().to_path_buf(),
        tracker.lease(tid, true),
    );
    let row = msgpack_row(&[("k", serde_json::json!(1)), ("pad", serde_json::json!("x"))]);
    spiller.push_build(&row).unwrap();
    assert!(tracker.active_bytes(tid) > 0);

    let big_row = msgpack_row(&[
        ("k", serde_json::json!(1)),
        ("pad", serde_json::json!("y".repeat(128))),
    ]);
    let err = spiller.push_build(&big_row).unwrap_err();
    assert!(
        matches!(err, crate::Error::ExecutionLimitExceeded { .. }),
        "expected QuotaExceeded, got {err:?}"
    );
    drop(spiller);
    assert_eq!(tracker.active_bytes(tid), 0);
}

#[cfg(target_os = "linux")]
#[path = "grace_spill_io_tests.rs"]
mod io_tests;
