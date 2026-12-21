/// A columnar `DECIMAL` / `UUID` row keeps its types, so it joins, groups
/// and routes with a schemaless native row holding the same values, and
/// a genuine text value stays apart.
#[test]
fn columnar_typed_cells_match_native_schemaless_rows() {
    use nodedb_query::msgpack_scan::{build_group_key, join_key_identity};
    use nodedb_types::Value;
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};

    let schema = ColumnarSchema::new(vec![
        ColumnDef::nullable("amount", ColumnType::Decimal(None)),
        ColumnDef::nullable("ref", ColumnType::Uuid),
    ])
    .expect("schema");
    let amount = Value::Decimal("5.25".parse().expect("decimal"));
    let reference = Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into());
    let (_, columnar) =
        super::columnar_row_to_doc(&schema, vec![amount.clone(), reference.clone()])
            .expect("columnar row");
    let schemaless = zerompk::to_msgpack_vec(&Value::Object(
        [
            ("amount".to_owned(), amount),
            ("ref".to_owned(), reference.clone()),
        ]
        .into_iter()
        .collect(),
    ))
    .expect("native row");
    for keys in [["amount"], ["ref"]] {
        assert_eq!(
            join_key_identity(&columnar, &keys).expect("columnar key"),
            join_key_identity(&schemaless, &keys).expect("native key"),
            "{keys:?}"
        );
        assert_eq!(
            nodedb_query::partition_hash(&columnar, &keys).expect("columnar route"),
            nodedb_query::partition_hash(&schemaless, &keys).expect("native route"),
        );
    }
    let crs = nodedb_crs::CrsContext::builtin_only();
    let group = [nodedb_query::expr::GroupKeySpec::column("amount")];
    assert_eq!(
        build_group_key(&columnar, &group, &crs).expect("columnar group"),
        build_group_key(&schemaless, &group, &crs).expect("native group"),
    );
    // A user string "5.25" is text, not the decimal.
    let text = zerompk::to_msgpack_vec(&Value::Object(
        [("amount".to_owned(), Value::String("5.25".into()))]
            .into_iter()
            .collect(),
    ))
    .expect("text row");
    assert_ne!(
        join_key_identity(&columnar, &["amount"]).expect("columnar key"),
        join_key_identity(&text, &["amount"]).expect("text key"),
    );
}

/// Storage key for a small test surrogate, keyed by a mnemonic letter so
/// call sites below read the same as the doc-id literals they replace.
fn key(surrogate: u32) -> nodedb_types::StorageKey {
    nodedb_types::StorageKey::for_surrogate(nodedb_types::Surrogate::new(surrogate))
}

/// Verify that `scan_collection_for_each` visits exactly the same
/// `(id, bytes)` set as `scan_collection` for a sparse/document collection.
///
/// Constructing a populated `CoreLoop` is feasible here via the shared
/// `make_core_with_dir` helper used throughout the executor test suite.
/// We insert a handful of documents via `core.sparse.put`, then compare
/// both scan outputs.
#[test]
fn for_each_matches_scan_collection_on_sparse_docs() {
    let dir = tempfile::tempdir().unwrap();
    let (core, _req_tx, _resp_rx) =
        crate::data::executor::core_loop::tests::make_core_with_dir(dir.path());

    let tid: u64 = 1;
    let coll = "scan_test";

    // Insert three schemaless documents via the sparse engine.
    // `sparse.put` writes raw bytes (here a minimal JSON blob that
    // `json_to_msgpack` will normalise to msgpack in both paths).
    let raw_a = b"{\"x\":1}";
    let raw_b = b"{\"x\":2}";
    let raw_c = b"{\"x\":3}";
    core.sparse
        .put(0, tid, coll, &key(1), raw_a, core.bitemporal_ordinal())
        .unwrap();
    core.sparse
        .put(0, tid, coll, &key(2), raw_b, core.bitemporal_ordinal())
        .unwrap();
    core.sparse
        .put(0, tid, coll, &key(3), raw_c, core.bitemporal_ordinal())
        .unwrap();

    // Collect via `scan_collection` (the reference output).
    let mut expected = core.scan_collection(0, tid, coll, usize::MAX).unwrap();
    expected.sort_by(|a, b| a.0.cmp(&b.0));

    // Collect via `scan_collection_for_each`.
    let mut actual: Vec<(String, Vec<u8>)> = Vec::new();
    core.scan_collection_for_each(0, tid, coll, |id, bytes| {
        actual.push((id.to_owned(), bytes.to_vec()));
        Ok(())
    })
    .unwrap();
    actual.sort_by(|a, b| a.0.cmp(&b.0));

    assert_eq!(
        expected.len(),
        actual.len(),
        "row counts must match: expected {}, got {}",
        expected.len(),
        actual.len()
    );
    assert_eq!(expected, actual, "id+bytes pairs must be identical");
}

/// Verify that `scan_collection_for_each` visits exactly the same
/// `(key, bytes)` set as `scan_collection` for a KV collection.
///
/// This guards the KV streaming path (`scan_for_each`) against drifting
/// from the materializing path (`scan`/`scan_kv`): both feed the shared
/// `kv_row_to_doc` helper, so output must be byte-identical.
#[test]
fn for_each_matches_scan_collection_on_kv() {
    use crate::engine::kv::test_support::row_surrogate;

    let dir = tempfile::tempdir().unwrap();
    let (mut core, _req_tx, _resp_rx) =
        crate::data::executor::core_loop::tests::make_core_with_dir(dir.path());

    let tid: u64 = 1;
    let coll = "kv_scan_test";
    let now_ms = crate::engine::kv::current_ms();

    // Insert three KV entries with empty-map msgpack values; the `key`
    // field is injected identically by both scan paths.
    let val = nodedb_types::value_to_msgpack(&nodedb_types::value::Value::Object(
        std::collections::HashMap::new(),
    ))
    .unwrap();
    core.kv_engine
        .put(crate::engine::kv::KvPutParams {
            database_id: 0,
            tenant_id: tid,
            collection: coll,
            key: b"a",
            value: &val,
            ttl_ms: 0,
            now_ms,
            surrogate: row_surrogate(b"a"),
        })
        .expect("a bound row writes");
    core.kv_engine
        .put(crate::engine::kv::KvPutParams {
            database_id: 0,
            tenant_id: tid,
            collection: coll,
            key: b"b",
            value: &val,
            ttl_ms: 0,
            now_ms,
            surrogate: row_surrogate(b"b"),
        })
        .expect("a bound row writes");
    core.kv_engine
        .put(crate::engine::kv::KvPutParams {
            database_id: 0,
            tenant_id: tid,
            collection: coll,
            key: b"c",
            value: &val,
            ttl_ms: 0,
            now_ms,
            surrogate: row_surrogate(b"c"),
        })
        .expect("a bound row writes");

    let mut expected = core.scan_collection(0, tid, coll, usize::MAX).unwrap();
    expected.sort_by(|a, b| a.0.cmp(&b.0));

    let mut actual: Vec<(String, Vec<u8>)> = Vec::new();
    core.scan_collection_for_each(0, tid, coll, |id, bytes| {
        actual.push((id.to_owned(), bytes.to_vec()));
        Ok(())
    })
    .unwrap();
    actual.sort_by(|a, b| a.0.cmp(&b.0));

    assert_eq!(
        expected.len(),
        actual.len(),
        "row counts must match: expected {}, got {}",
        expected.len(),
        actual.len()
    );
    assert_eq!(expected, actual, "key+bytes pairs must be identical");
}

/// ORDER contract: `scan_collection_for_each` must yield rows in the exact
/// same order as `scan_collection`, not merely the same set.
///
/// We insert sparse/document rows in an intentionally non-sorted order
/// ("d", "a", "c", "b") so that a bug which sorts internally would produce
/// a different sequence from one that doesn't — making an accidental
/// coincidence of order impossible to hide.  Neither vector is sorted
/// before the assertion.
#[test]
fn for_each_matches_scan_collection_order_on_sparse_docs() {
    let dir = tempfile::tempdir().unwrap();
    let (core, _req_tx, _resp_rx) =
        crate::data::executor::core_loop::tests::make_core_with_dir(dir.path());

    let tid: u64 = 1;
    let coll = "scan_order_sparse";

    // Insert in non-alphabetical order so insertion order != sorted order.
    // If either scan path sorts internally the assertion will catch the divergence.
    core.sparse
        .put(
            0,
            tid,
            coll,
            &key(4),
            b"{\"v\":4}",
            core.bitemporal_ordinal(),
        )
        .unwrap();
    core.sparse
        .put(
            0,
            tid,
            coll,
            &key(1),
            b"{\"v\":1}",
            core.bitemporal_ordinal(),
        )
        .unwrap();
    core.sparse
        .put(
            0,
            tid,
            coll,
            &key(3),
            b"{\"v\":3}",
            core.bitemporal_ordinal(),
        )
        .unwrap();
    core.sparse
        .put(
            0,
            tid,
            coll,
            &key(2),
            b"{\"v\":2}",
            core.bitemporal_ordinal(),
        )
        .unwrap();

    // Reference output — NOT sorted.
    let expected = core.scan_collection(0, tid, coll, usize::MAX).unwrap();

    // Streaming output — NOT sorted.
    let mut actual: Vec<(String, Vec<u8>)> = Vec::new();
    core.scan_collection_for_each(0, tid, coll, |id, bytes| {
        actual.push((id.to_owned(), bytes.to_vec()));
        Ok(())
    })
    .unwrap();

    assert_eq!(
        expected.len(),
        actual.len(),
        "row counts must match: expected {}, got {}",
        expected.len(),
        actual.len(),
    );
    assert_eq!(
        expected, actual,
        "scan_collection_for_each must yield rows in the identical order \
         as scan_collection (ORDER contract, not merely SET equality)"
    );
}

/// ORDER contract: `scan_collection_for_each` must yield KV rows in the
/// exact same order as `scan_collection`.
///
/// Keys are inserted as "k3", "k1", "k4", "k2" — deliberately non-sorted —
/// so that a path that sorts keys produces a different sequence from one
/// that preserves scan order, making an accidental coincidence impossible.
/// Neither vector is sorted before the assertion.
#[test]
fn for_each_matches_scan_collection_order_on_kv() {
    use crate::engine::kv::test_support::row_surrogate;

    let dir = tempfile::tempdir().unwrap();
    let (mut core, _req_tx, _resp_rx) =
        crate::data::executor::core_loop::tests::make_core_with_dir(dir.path());

    let tid: u64 = 1;
    let coll = "scan_order_kv";
    let now_ms = crate::engine::kv::current_ms();

    // Empty-map msgpack value; the `key` field is injected by kv_row_to_doc.
    let val = nodedb_types::value_to_msgpack(&nodedb_types::value::Value::Object(
        std::collections::HashMap::new(),
    ))
    .unwrap();

    // Insert in non-sorted order: "k3", "k1", "k4", "k2".
    core.kv_engine
        .put(crate::engine::kv::KvPutParams {
            database_id: 0,
            tenant_id: tid,
            collection: coll,
            key: b"k3",
            value: &val,
            ttl_ms: 0,
            now_ms,
            surrogate: row_surrogate(b"k3"),
        })
        .expect("a bound row writes");
    core.kv_engine
        .put(crate::engine::kv::KvPutParams {
            database_id: 0,
            tenant_id: tid,
            collection: coll,
            key: b"k1",
            value: &val,
            ttl_ms: 0,
            now_ms,
            surrogate: row_surrogate(b"k1"),
        })
        .expect("a bound row writes");
    core.kv_engine
        .put(crate::engine::kv::KvPutParams {
            database_id: 0,
            tenant_id: tid,
            collection: coll,
            key: b"k4",
            value: &val,
            ttl_ms: 0,
            now_ms,
            surrogate: row_surrogate(b"k4"),
        })
        .expect("a bound row writes");
    core.kv_engine
        .put(crate::engine::kv::KvPutParams {
            database_id: 0,
            tenant_id: tid,
            collection: coll,
            key: b"k2",
            value: &val,
            ttl_ms: 0,
            now_ms,
            surrogate: row_surrogate(b"k2"),
        })
        .expect("a bound row writes");

    // Reference output — NOT sorted.
    let expected = core.scan_collection(0, tid, coll, usize::MAX).unwrap();

    // Streaming output — NOT sorted.
    let mut actual: Vec<(String, Vec<u8>)> = Vec::new();
    core.scan_collection_for_each(0, tid, coll, |id, bytes| {
        actual.push((id.to_owned(), bytes.to_vec()));
        Ok(())
    })
    .unwrap();

    assert_eq!(
        expected.len(),
        actual.len(),
        "row counts must match: expected {}, got {}",
        expected.len(),
        actual.len(),
    );
    assert_eq!(
        expected, actual,
        "scan_collection_for_each must yield KV rows in the identical order \
         as scan_collection (ORDER contract, not merely SET equality)"
    );
}

// NOTE: Columnar order-equivalence is not covered by a unit test here.
//
// `scan_collection_for_each` for columnar collections materialises the
// batch via the same `scan_columnar` call used by `scan_collection` (the
// streamed and materialised paths share one code path for columnar — see
// the comment in `scan_collection_for_each` step 2), so the ORDER contract
// is structurally guaranteed for columnar at the source-code level rather
// than being an independent divergence risk.
//
// Adding a columnar ORDER test here would require spinning up a
// `ColumnarEngine` / `ColumnarMemtable` entry in `CoreLoop`'s internal
// maps (neither `make_core_with_dir` nor any other helper in this test
// suite exposes a way to pre-populate `columnar_memtables` or
// `columnar_engines` without going through the full engine-init path).
// That setup is exercised by the columnar-specific integration tests in
// `nodedb/tests/executor_tests/` (e.g. `test_cross_type_join`).
// A follow-up can add a columnar order unit test once a suitable
// `make_core_with_columnar_collection` helper exists.

/// Verify that a callback error from `scan_collection_for_each` is
/// propagated immediately and stops iteration.
#[test]
fn for_each_propagates_callback_error() {
    let dir = tempfile::tempdir().unwrap();
    let (core, _req_tx, _resp_rx) =
        crate::data::executor::core_loop::tests::make_core_with_dir(dir.path());

    let tid: u64 = 1;
    let coll = "err_test";
    core.sparse
        .put(
            0,
            tid,
            coll,
            &key(1),
            b"{\"v\":1}",
            core.bitemporal_ordinal(),
        )
        .unwrap();
    core.sparse
        .put(
            0,
            tid,
            coll,
            &key(2),
            b"{\"v\":2}",
            core.bitemporal_ordinal(),
        )
        .unwrap();

    let mut calls = 0usize;
    let result = core.scan_collection_for_each(0, tid, coll, |_id, _bytes| {
        calls += 1;
        Err(crate::Error::Internal {
            detail: "deliberate test error".into(),
        })
    });

    assert!(result.is_err(), "error from callback must be propagated");
    assert_eq!(calls, 1, "iteration must stop after the first error");
}
