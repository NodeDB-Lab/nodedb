// SPDX-License-Identifier: BUSL-1.1

use super::super::super::grace_partitioner::grace_join_in_memory;
use super::*;

/// budget = 1 forces EVERY partition to spill; assert the spilling path
/// is multiset-equivalent to the in-memory reference for every join
/// type and a couple of partition counts.
#[test]
fn spilling_matches_in_memory_reference_all_join_types() {
    let (build, probe) = single_key_fixtures();
    let build_keys = ["k"];
    let probe_keys = ["k"];

    for jt in ALL_JOIN_TYPES {
        let spec = GraceSpec {
            build_keys: &build_keys,
            probe_keys: &probe_keys,
            join_type: jt,
            limit: usize::MAX,
            probe_collection: "l",
            index_collection: "r",
            emit_unmatched_right: true,
        };
        // partitions=4 matches the reference's own clamp rules
        let want =
            as_multiset(grace_join_in_memory(build.clone(), probe.clone(), 4, &spec).unwrap());

        for p in [1usize, 4] {
            let dir = tempfile::tempdir().unwrap();
            let got = run_spiller(
                &build,
                &probe,
                p,
                /* per_partition_budget */ 1, // force spill to disk
                // materialize_cap large → NO re-partition. This test is a
                // spill→materialize→probe correctness oracle (== in-memory
                // reference), not a re-partition test.
                /* materialize_cap */
                64 * 1024 * 1024,
                dir.path().to_path_buf(),
                &spec,
            );
            assert_eq!(
                want,
                as_multiset(got),
                "SPILLING join_type={jt} partitions={p} multiset mismatch"
            );
        }
    }
}

/// Composite-key spilling equivalence for inner + left.
#[test]
fn spilling_matches_reference_composite_key() {
    let build = vec![
        (
            "b1".into(),
            msgpack_row(&[
                ("a", serde_json::json!(1)),
                ("b", serde_json::json!("x")),
                ("rv", serde_json::json!("r1")),
            ]),
        ),
        (
            "b2".into(),
            msgpack_row(&[
                ("a", serde_json::json!(1)),
                ("b", serde_json::json!("y")),
                ("rv", serde_json::json!("r2")),
            ]),
        ),
        (
            "b3".into(),
            msgpack_row(&[
                ("a", serde_json::json!(1)),
                ("b", serde_json::json!("x")),
                ("rv", serde_json::json!("r1dup")),
            ]),
        ), // dup composite
    ];
    let probe = vec![
        (
            "p1".into(),
            msgpack_row(&[
                ("a", serde_json::json!(1)),
                ("b", serde_json::json!("x")),
                ("lv", serde_json::json!("l1")),
            ]),
        ),
        (
            "p2".into(),
            msgpack_row(&[
                ("a", serde_json::json!(5)),
                ("b", serde_json::json!("z")),
                ("lv", serde_json::json!("nomatch")),
            ]),
        ),
    ];
    let build_keys = ["a", "b"];
    let probe_keys = ["a", "b"];

    for jt in ["inner", "left"] {
        let spec = GraceSpec {
            build_keys: &build_keys,
            probe_keys: &probe_keys,
            join_type: jt,
            limit: usize::MAX,
            probe_collection: "l",
            index_collection: "r",
            emit_unmatched_right: true,
        };
        let want =
            as_multiset(grace_join_in_memory(build.clone(), probe.clone(), 4, &spec).unwrap());
        for p in [1usize, 4] {
            let dir = tempfile::tempdir().unwrap();
            // budget=1 forces spill; materialize_cap large → no re-partition.
            // Spill→materialize→probe correctness oracle for composite keys.
            let got = run_spiller(
                &build,
                &probe,
                p,
                1,
                64 * 1024 * 1024,
                dir.path().to_path_buf(),
                &spec,
            );
            assert_eq!(
                want,
                as_multiset(got),
                "SPILLING composite join_type={jt} partitions={p}"
            );
        }
    }
}

/// Non-spilling path (huge budget) must also match the reference — this
/// confirms the pure in-memory branch of the spiller is equivalent.
#[test]
fn non_spilling_matches_in_memory_reference() {
    let (build, probe) = single_key_fixtures();
    let build_keys = ["k"];
    let probe_keys = ["k"];

    for jt in ALL_JOIN_TYPES {
        let spec = GraceSpec {
            build_keys: &build_keys,
            probe_keys: &probe_keys,
            join_type: jt,
            limit: usize::MAX,
            probe_collection: "l",
            index_collection: "r",
            emit_unmatched_right: true,
        };
        let want =
            as_multiset(grace_join_in_memory(build.clone(), probe.clone(), 4, &spec).unwrap());
        for p in [1usize, 4] {
            let dir = tempfile::tempdir().unwrap();
            let got = run_spiller(
                &build,
                &probe,
                p,
                /* per_partition_budget */ 64 * 1024 * 1024, // never spill
                /* materialize_cap */ 64 * 1024 * 1024, // never re-partition
                dir.path().to_path_buf(),
                &spec,
            );
            assert_eq!(
                want,
                as_multiset(got),
                "NON-SPILLING join_type={jt} partitions={p} multiset mismatch"
            );
        }
    }
}

/// SKEWED build with DISTINCT keys forced into ONE top-level partition
/// (partitions=1) under a tiny per-partition budget so the partition
/// spills and is oversized → the work queue RE-PARTITIONS it. With
/// distinct keys the re-partition genuinely splits the data, so the join
/// must COMPLETE with the full, correct result (multiset-equal to the
/// in-memory reference). This is the regression guard against the old
/// whole-partition materialization OOM.
#[test]
fn skewed_distinct_keys_completes_via_repartition() {
    const N: i64 = 200;
    let build: Vec<(String, Vec<u8>)> = (0..N)
        .map(|k| {
            (
                format!("b{k}"),
                msgpack_row(&[
                    ("k", serde_json::json!(k)),
                    ("rv", serde_json::json!(format!("r{k}"))),
                ]),
            )
        })
        .collect();
    let probe: Vec<(String, Vec<u8>)> = (0..N)
        .map(|k| {
            (
                format!("p{k}"),
                msgpack_row(&[
                    ("k", serde_json::json!(k)),
                    ("lv", serde_json::json!(format!("l{k}"))),
                ]),
            )
        })
        .collect();

    let build_keys = ["k"];
    let probe_keys = ["k"];

    for jt in ["inner", "left", "right", "full"] {
        let spec = GraceSpec {
            build_keys: &build_keys,
            probe_keys: &probe_keys,
            join_type: jt,
            limit: usize::MAX,
            probe_collection: "l",
            index_collection: "r",
            emit_unmatched_right: true,
        };
        let want =
            as_multiset(grace_join_in_memory(build.clone(), probe.clone(), 1, &spec).unwrap());
        let dir = tempfile::tempdir().unwrap();
        let got = run_spiller(
            &build,
            &probe,
            /* partitions */ 1,
            /* per_partition_budget */ 1, // force spill + oversize
            /* materialize_cap */ 1024,
            dir.path().to_path_buf(),
            &spec,
        );
        assert_eq!(
            want.len(),
            N as usize,
            "fixture sanity: expected {N} matches for inner-style join_type={jt}"
        );
        assert_eq!(
            want,
            as_multiset(got),
            "SKEWED-DISTINCT join_type={jt}: re-partition must produce the full result"
        );
    }
}

/// IDENTICAL-key skew: every build (and probe) row carries the SAME join
/// key, so it is unsplittable at every seed/depth. Under a tiny budget the
/// single partition spills, is oversized, and re-partition keeps routing
/// every row into one sub-partition forever → the depth cap MUST surface
/// `MemoryExhausted` rather than OOM or panic.
#[test]
fn identical_key_skew_hits_depth_cap_error() {
    const N: i64 = 500;
    let build: Vec<(String, Vec<u8>)> = (0..N)
        .map(|i| {
            (
                format!("b{i}"),
                msgpack_row(&[
                    ("k", serde_json::json!(1)),
                    ("rv", serde_json::json!(format!("r{i}"))),
                ]),
            )
        })
        .collect();
    let probe: Vec<(String, Vec<u8>)> = (0..N)
        .map(|i| {
            (
                format!("p{i}"),
                msgpack_row(&[
                    ("k", serde_json::json!(1)),
                    ("lv", serde_json::json!(format!("l{i}"))),
                ]),
            )
        })
        .collect();

    let build_keys = ["k"];
    let probe_keys = ["k"];
    let spec = GraceSpec {
        build_keys: &build_keys,
        probe_keys: &probe_keys,
        join_type: "inner",
        limit: usize::MAX,
        probe_collection: "l",
        index_collection: "r",
        emit_unmatched_right: true,
    };

    let dir = tempfile::tempdir().unwrap();
    let result = run_spiller_result(
        &build,
        &probe,
        /* partitions */ 1,
        /* per_partition_budget */ 1,
        /* materialize_cap */ 1024,
        dir.path().to_path_buf(),
        &spec,
    );
    match result {
        Err(crate::Error::MemoryExhausted { engine }) => {
            assert_eq!(engine, "grace-join", "depth-cap error engine tag");
        }
        other => {
            panic!("identical-key skew must hit the depth cap with MemoryExhausted, got {other:?}")
        }
    }
}

/// `NOT IN` over a forced spill (every partition spills) matches the
/// whole-build-side in-memory result: a NULL in the build side, an
/// empty build side, and the plain case, with NULL and missing probe
/// keys in every case.
#[test]
fn null_aware_anti_spilling_matches_in_memory() {
    let (plain_build, probe) = single_key_fixtures();
    let non_null_build: Vec<(String, Vec<u8>)> = plain_build
        .iter()
        .filter(|(id, _)| id != "b5")
        .cloned()
        .collect();
    let mut null_build = non_null_build.clone();
    null_build.push((
        "bn".into(),
        msgpack_row(&[
            ("k", serde_json::Value::Null),
            ("rv", serde_json::json!("rn")),
        ]),
    ));
    let mut probe = probe;
    probe.push((
        "pn".into(),
        msgpack_row(&[
            ("k", serde_json::Value::Null),
            ("lv", serde_json::json!("ln")),
        ]),
    ));
    let build_keys = ["k"];
    let probe_keys = ["k"];
    let spec = GraceSpec {
        build_keys: &build_keys,
        probe_keys: &probe_keys,
        join_type: NULL_AWARE_ANTI,
        limit: usize::MAX,
        probe_collection: "l",
        index_collection: "r",
        emit_unmatched_right: true,
    };
    let cases: [(&str, DocSet, usize); 4] = [
        ("plain", non_null_build, 1),
        ("null in build", null_build, 0),
        ("missing key in build", plain_build, 0),
        ("empty build", Vec::new(), probe.len()),
    ];
    for (name, build, expected_rows) in cases {
        let want =
            as_multiset(grace_join_in_memory(build.clone(), probe.clone(), 4, &spec).unwrap());
        assert_eq!(want.len(), expected_rows, "{name}: in-memory row count");
        for p in [1usize, 4, 16] {
            let dir = tempfile::tempdir().unwrap();
            let got = run_spiller(
                &build,
                &probe,
                p,
                /* per_partition_budget */ 1,
                /* materialize_cap */ 64 * 1024 * 1024,
                dir.path().to_path_buf(),
                &spec,
            );
            assert_eq!(want, as_multiset(got), "{name} partitions={p}");
        }
    }
}

/// A composite `NOT IN` over a forced spill matches the in-memory
/// row comparison, with NULL-bearing rows on both sides.
#[test]
fn composite_null_aware_anti_spilling_matches_in_memory() {
    let tuple = |id: &str, a: serde_json::Value, b: serde_json::Value| {
        (id.to_owned(), msgpack_row(&[("a", a), ("b", b)]))
    };
    use serde_json::{Value::Null, json};
    let build = vec![
        tuple("b1", json!(2), Null),
        tuple("b2", json!(5), json!(6)),
        tuple("b3", json!(7), json!(8)),
    ];
    let probe = vec![
        tuple("p1", json!(1), json!(1)), // kept: (2,NULL) differs on a
        tuple("p2", json!(2), json!(9)), // dropped: (2,NULL) unknown
        tuple("p3", json!(5), Null),     // dropped: (5,6) unknown
        tuple("p4", json!(9), Null),     // kept
        tuple("p5", json!(7), json!(8)), // dropped: exact match
        tuple("p6", Null, Null),         // dropped: unknown against all
    ];
    let build_keys = ["a", "b"];
    let probe_keys = ["a", "b"];
    let spec = GraceSpec {
        build_keys: &build_keys,
        probe_keys: &probe_keys,
        join_type: NULL_AWARE_ANTI,
        limit: usize::MAX,
        probe_collection: "l",
        index_collection: "r",
        emit_unmatched_right: true,
    };
    let want = as_multiset(grace_join_in_memory(build.clone(), probe.clone(), 4, &spec).unwrap());
    assert_eq!(want.len(), 2, "p1 and p4");
    for p in [1usize, 4, 16] {
        let dir = tempfile::tempdir().unwrap();
        let got = run_spiller(
            &build,
            &probe,
            p,
            /* per_partition_budget */ 1,
            /* materialize_cap */ 64 * 1024 * 1024,
            dir.path().to_path_buf(),
            &spec,
        );
        assert_eq!(want, as_multiset(got), "partitions={p}");
    }
}
