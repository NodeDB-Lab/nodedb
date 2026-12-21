use super::*;

/// A side of a join: `(doc_id, raw msgpack bytes)` pairs — the shape
/// `execute_hash_join` materializes and `grace_join_in_memory` consumes.
type DocSet = Vec<(String, Vec<u8>)>;

/// Build a msgpack map fixture using the same helper the existing join
/// tests use (`nodedb_types::json_to_msgpack`), NOT serde_json directly.
fn msgpack_row(fields: &[(&str, serde_json::Value)]) -> Vec<u8> {
    let mut map = serde_json::Map::new();
    for (k, v) in fields {
        map.insert((*k).to_string(), v.clone());
    }
    nodedb_types::json_to_msgpack(&serde_json::Value::Object(map)).unwrap()
}

/// Sort a result set so it can be compared as a MULTISET (duplicates must
/// be preserved, order must not matter).
fn as_multiset(mut rows: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
    rows.sort();
    rows
}

/// Reference: the un-partitioned single-index probe — exactly what
/// `execute_hash_join` does today.
fn reference(
    build_docs: &[(String, Vec<u8>)],
    probe_docs: &[(String, Vec<u8>)],
    spec: &GraceSpec,
) -> Vec<Vec<u8>> {
    let index = HashIndex::build(build_docs, spec.build_keys).unwrap();
    let no_deadline = DeadlineCheck::none();
    probe_hash_index(&ProbeParams {
        probe_docs,
        index: &index,
        index_docs: build_docs,
        probe_keys: spec.probe_keys,
        join_type: spec.join_type,
        limit: spec.limit,
        probe_collection: spec.probe_collection,
        index_collection: spec.index_collection,
        join_filters: None,
        emit_unmatched_right: spec.emit_unmatched_right,
        output_budget: None,
        deadline: &no_deadline,
    })
    .unwrap()
}

/// Single-key fixtures: matches, non-matches, duplicate keys (count must be
/// preserved), and a row MISSING the key field on each side.
fn single_key_fixtures() -> (DocSet, DocSet) {
    // Build (RIGHT) side.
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
    // Probe (LEFT) side.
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

const ALL_JOIN_TYPES: [&str; 7] = ["inner", "left", "right", "full", "semi", "anti", "cross"];

#[test]
fn multiset_equivalence_all_join_types_all_partition_counts() {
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
        let want = as_multiset(reference(&build, &probe, &spec));

        for p in [1usize, 2, 4, 8] {
            let candidate = grace_join_in_memory(build.clone(), probe.clone(), p, &spec).unwrap();
            assert_eq!(
                want,
                as_multiset(candidate),
                "join_type={jt} partitions={p} multiset mismatch"
            );
        }
    }
}

#[test]
fn composite_key_equivalence_inner_and_left() {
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
                ("a", serde_json::json!(2)),
                ("b", serde_json::json!("x")),
                ("rv", serde_json::json!("r3")),
            ]),
        ),
        (
            "b4".into(),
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
                ("a", serde_json::json!(2)),
                ("b", serde_json::json!("x")),
                ("lv", serde_json::json!("l3")),
            ]),
        ),
        (
            "p3".into(),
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
        let want = as_multiset(reference(&build, &probe, &spec));
        for p in [1usize, 2, 4, 8] {
            let candidate = grace_join_in_memory(build.clone(), probe.clone(), p, &spec).unwrap();
            assert_eq!(
                want,
                as_multiset(candidate),
                "composite join_type={jt} partitions={p}"
            );
        }
    }
}

#[test]
fn empty_build_docs_matches_reference() {
    let (_, probe) = single_key_fixtures();
    let build: Vec<(String, Vec<u8>)> = Vec::new();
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
        let want = as_multiset(reference(&build, &probe, &spec));
        for p in [1usize, 2, 4, 8] {
            let candidate = grace_join_in_memory(build.clone(), probe.clone(), p, &spec).unwrap();
            assert_eq!(
                want,
                as_multiset(candidate),
                "empty build join_type={jt} p={p}"
            );
        }
    }
}

#[test]
fn empty_probe_docs_matches_reference() {
    let (build, _) = single_key_fixtures();
    let probe: Vec<(String, Vec<u8>)> = Vec::new();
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
        let want = as_multiset(reference(&build, &probe, &spec));
        for p in [1usize, 2, 4, 8] {
            let candidate = grace_join_in_memory(build.clone(), probe.clone(), p, &spec).unwrap();
            assert_eq!(
                want,
                as_multiset(candidate),
                "empty probe join_type={jt} p={p}"
            );
        }
    }
}

#[test]
fn limit_truncation_caps_output() {
    let (build, probe) = single_key_fixtures();
    let build_keys = ["k"];
    let probe_keys = ["k"];

    // Reference (unbounded) inner-join count, to pick a smaller limit.
    let unbounded_spec = GraceSpec {
        build_keys: &build_keys,
        probe_keys: &probe_keys,
        join_type: "inner",
        limit: usize::MAX,
        probe_collection: "l",
        index_collection: "r",
        emit_unmatched_right: true,
    };
    let full = reference(&build, &probe, &unbounded_spec);
    assert!(full.len() >= 2, "fixture must produce >= 2 inner rows");
    let limit = full.len() - 1;

    let limited_spec = GraceSpec {
        limit,
        ..unbounded_spec
    };
    for p in [1usize, 2, 4, 8] {
        let candidate =
            grace_join_in_memory(build.clone(), probe.clone(), p, &limited_spec).unwrap();
        assert_eq!(candidate.len(), limit, "limit truncation p={p}");
    }
}

#[test]
fn partition_hash_is_stable_for_equal_key_bytes() {
    // Same key value bytes → identical partition hash across calls, even
    // when surrounding fields differ. This is the co-location invariant.
    let a = msgpack_row(&[("k", serde_json::json!(42)), ("x", serde_json::json!("a"))]);
    let b = msgpack_row(&[
        ("k", serde_json::json!(42)),
        ("y", serde_json::json!("different")),
    ]);
    let keys = ["k"];
    assert_eq!(
        partition_hash(&a, &keys).unwrap(),
        partition_hash(&b, &keys).unwrap()
    );

    // A missing key on both sides reads NULL and hashes identically.
    let m1 = msgpack_row(&[("other", serde_json::json!(1))]);
    let m2 = msgpack_row(&[("nope", serde_json::json!(2))]);
    assert_eq!(
        partition_hash(&m1, &keys).unwrap(),
        partition_hash(&m2, &keys).unwrap()
    );
}

#[test]
fn partition_hash_delegates_to_seed_zero() {
    // `partition_hash` MUST be exactly `partition_hash_seeded(.., 0)` so the
    // spiller's top-level routing is unchanged by the seeded refactor.
    let keys = ["k"];
    for v in 0..32i64 {
        let row = msgpack_row(&[("k", serde_json::json!(v))]);
        assert_eq!(
            partition_hash(&row, &keys).unwrap(),
            partition_hash_seeded(&row, &keys, 0).unwrap(),
            "partition_hash must equal seed=0 for v={v}"
        );
    }
}

#[test]
fn partition_hash_seeded_redistributes_distinct_keys() {
    // Distinct keys that collide into a small number of buckets under one
    // seed should land in a DIFFERENT bucket distribution under another
    // seed — i.e. re-partitioning makes progress for distinct keys.
    let keys = ["k"];
    const BUCKETS: u64 = 8;

    let dist = |seed: u64| -> Vec<u64> {
        (0..64i64)
            .map(|v| {
                let row = msgpack_row(&[("k", serde_json::json!(v))]);
                partition_hash_seeded(&row, &keys, seed).unwrap() % BUCKETS
            })
            .collect()
    };

    let d0 = dist(0);
    let d1 = dist(1);
    // The two seedings must not produce identical per-key bucket assignments
    // for every key (that would mean re-partition made no progress).
    assert_ne!(d0, d1, "seed change must redistribute distinct keys");

    // Equal key bytes still co-locate WITHIN a seed (co-location invariant).
    let a = msgpack_row(&[("k", serde_json::json!(42)), ("x", serde_json::json!("a"))]);
    let b = msgpack_row(&[("k", serde_json::json!(42)), ("y", serde_json::json!("b"))]);
    for seed in [0u64, 1, 7, 99] {
        assert_eq!(
            partition_hash_seeded(&a, &keys, seed).unwrap(),
            partition_hash_seeded(&b, &keys, seed).unwrap(),
            "equal key bytes must co-locate within seed={seed}"
        );
    }
}
