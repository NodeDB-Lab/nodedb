use super::*;
use nodedb_types::{QualifiedCollection, Value};

fn body(fields: &[(&str, &str)]) -> Vec<u8> {
    let obj = fields
        .iter()
        .map(|(k, v)| ((*k).to_string(), Value::String((*v).to_string())))
        .collect();
    nodedb_types::value_to_msgpack(&Value::Object(obj)).unwrap()
}

/// `{id: <storage key>, data: <body>}` rows, as a plain document scan
/// returns them.
fn scan_rows(rows: &[(u32, Vec<u8>)]) -> Vec<u8> {
    let mut buf = Vec::new();
    msgpack_scan::write_array_header(&mut buf, rows.len());
    for (surrogate, data) in rows {
        msgpack_scan::write_map_header(&mut buf, 2);
        msgpack_scan::write_kv_str(&mut buf, "id", &format!("{surrogate:08x}"));
        msgpack_scan::write_kv_raw(&mut buf, "data", data);
    }
    buf
}

fn doc_scan(projection: Vec<String>) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::Scan {
        collection: QualifiedCollection::new(nodedb_types::DatabaseId::new(1025), "docs"),
        limit: usize::MAX,
        offset: 0,
        sort_keys: Vec::new(),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        distinct: false,
        projection,
        computed_columns: Vec::new(),
        window_functions: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        prefilter: None,
    })
}

/// A target row with no copy-up mapping hides its source twin by primary
/// key, with no surrogate binding anywhere: the two rows carry different
/// surrogates. A source row the target does not hold stays.
#[test]
fn target_row_without_mapping_reads_once() {
    let plan = doc_scan(Vec::new());
    let shape = plain_row_scan(&plan).unwrap();
    let target = scan_rows(&[(50, body(&[("id", "d1"), ("content", "old1")]))]);
    let source = scan_rows(&[
        (10, body(&[("id", "d1"), ("content", "old1")])),
        (11, body(&[("id", "d2"), ("content", "old2")])),
    ]);

    let shadowed = row_keys(shape, &plan, &target, None).expect("keys");
    assert_eq!(shadowed, HashSet::from(["d1".to_string()]));
    let kept = drop_shadowed_rows(shape, &source, None, &shadowed).unwrap();
    assert_eq!(
        row_keys(shape, &plan, &kept, None).expect("keys"),
        HashSet::from(["d2".to_string()])
    );
}

/// A declared primary key column names the row, not `id`.
#[test]
fn declared_primary_key_names_the_row() {
    let plan = doc_scan(Vec::new());
    let target = scan_rows(&[(50, body(&[("sku", "a"), ("id", "x")]))]);
    let source = scan_rows(&[(10, body(&[("sku", "a"), ("id", "y")]))]);
    let shadowed = row_keys(RowScan::Document, &plan, &target, Some("sku")).expect("keys");
    let kept = drop_shadowed_rows(RowScan::Document, &source, Some("sku"), &shadowed).unwrap();
    assert!(
        row_keys(RowScan::Document, &plan, &kept, Some("sku"))
            .expect("keys")
            .is_empty()
    );
}

/// Projected rows are never shadowed: their `id` can be a user column.
#[test]
fn projected_scan_is_not_a_plain_row_scan() {
    assert_eq!(plain_row_scan(&doc_scan(vec!["id".into()])), None);
    assert_eq!(
        plain_row_scan(&doc_scan(Vec::new())),
        Some(RowScan::Document)
    );
}

#[test]
fn kv_rows_shadow_by_key() {
    let mut target = Vec::new();
    msgpack_scan::write_array_header(&mut target, 1);
    target.extend_from_slice(&msgpack_scan::build_str_map(&[
        ("key", "k1"),
        ("value", "new"),
    ]));
    let mut source = Vec::new();
    msgpack_scan::write_array_header(&mut source, 2);
    source.extend_from_slice(&msgpack_scan::build_str_map(&[
        ("key", "k1"),
        ("value", "old"),
    ]));
    source.extend_from_slice(&msgpack_scan::build_str_map(&[
        ("key", "k2"),
        ("value", "old"),
    ]));

    let plan = doc_scan(Vec::new());
    let shadowed = row_keys(RowScan::KvBatch, &plan, &target, None).expect("keys");
    let kept = drop_shadowed_rows(RowScan::KvBatch, &source, None, &shadowed).unwrap();
    assert_eq!(
        row_keys(RowScan::KvBatch, &plan, &kept, None).expect("keys"),
        HashSet::from(["k2".to_string()])
    );
}

fn kv_scan(sync_envelopes: bool) -> PhysicalPlan {
    PhysicalPlan::Kv(nodedb_physical::physical_plan::KvOp::Scan {
        collection: QualifiedCollection::new(nodedb_types::DatabaseId::new(1025), "kv"),
        cursor: Vec::new(),
        count: usize::MAX,
        filters: Vec::new(),
        rls_filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        match_pattern: None,
        sort_keys: Vec::new(),
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        sync_envelopes,
        include_cursor: false,
    })
}

/// Envelopes shadow by their `id`. A body `key` cell names nothing.
#[test]
fn kv_envelopes_shadow_by_id_not_by_a_body_key() {
    use crate::data::executor::response_codec::{StampedRow, encode_stamped_document_rows};
    let envelope = |id: &str, body: &[(&str, &str)]| StampedRow {
        id: id.into(),
        data: msgpack_scan::build_str_map(body),
        valid_from_ms: i64::MIN,
        valid_until_ms: i64::MAX,
        crdt_bytes: Vec::new(),
    };
    let plan = kv_scan(true);
    let shape = plain_row_scan(&plan).expect("an envelope scan is a row scan");
    assert_eq!(shape, RowScan::KvEnvelope);
    let target = encode_stamped_document_rows(&[envelope("real", &[("v", "new")])]);
    let source = encode_stamped_document_rows(&[
        envelope("real", &[("key", "decoy"), ("v", "old")]),
        envelope("other", &[("key", "real"), ("v", "kept")]),
    ]);
    let shadowed = row_keys(shape, &plan, &target, None).expect("keys");
    assert_eq!(shadowed, HashSet::from(["real".to_string()]));
    let kept = drop_shadowed_rows(shape, &source, None, &shadowed).unwrap();
    assert_eq!(
        row_keys(shape, &plan, &kept, None).expect("keys"),
        HashSet::from(["other".to_string()])
    );
}

/// A plain KV scan is never shadowed on its bare rows.
#[test]
fn a_plain_kv_scan_is_not_a_row_scan() {
    assert_eq!(plain_row_scan(&kv_scan(false)), None);
}

/// A point read's row is named by its plan key, whatever its body holds.
#[test]
fn a_kv_point_read_is_named_by_its_plan_key() {
    let plan = PhysicalPlan::Kv(nodedb_physical::physical_plan::KvOp::Get {
        collection: QualifiedCollection::new(nodedb_types::DatabaseId::new(1025), "kv"),
        key: b"real".to_vec(),
        rls_filters: Vec::new(),
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    let shape = plain_row_scan(&plan).expect("a point read is a row scan");
    assert_eq!(shape, RowScan::KvPoint);
    let body = msgpack_scan::build_str_map(&[("key", "decoy"), ("v", "new")]);
    assert_eq!(
        row_keys(shape, &plan, &body, None).expect("keys"),
        HashSet::from(["real".to_string()])
    );
    assert!(row_keys(shape, &plan, &[], None).expect("keys").is_empty());
}
