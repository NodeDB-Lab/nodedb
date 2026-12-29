use super::*;
use crate::data::executor::response_codec::{StampedRow, encode_stamped_document_rows};
use nodedb_physical::physical_plan::ExchangeMode;
use nodedb_types::{QualifiedCollection, SystemTimeScope};

fn plain_scan(count: usize, sort_keys: Vec<SortKeySpec>) -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Scan {
        collection: QualifiedCollection::new(nodedb_types::DatabaseId::new(1025), "kv"),
        cursor: Vec::new(),
        count,
        filters: Vec::new(),
        rls_filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        match_pattern: None,
        sort_keys,
        surrogate_ceiling: Some(9),
        system_time: SystemTimeScope::Current,
        sync_envelopes: false,
        include_cursor: false,
    })
}

fn gather(child: PhysicalPlan) -> PhysicalPlan {
    PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
        child: Box::new(child),
        mode: ExchangeMode::Gather {
            as_aggregate: false,
        },
    }))
}

/// A limited scan reads every row as envelopes, under its gather, and
/// leaves the limit to the tail.
#[test]
fn a_limited_scan_reads_every_row_and_cuts_in_the_tail() {
    let (scan, tail) = split_kv_scan(&gather(plain_scan(2, Vec::new())))
        .expect("split")
        .expect("a plain KV scan read");
    let PhysicalPlan::Query(QueryOp::Exchange(op)) = &scan else {
        panic!("the envelope scan keeps its gather: {scan:?}");
    };
    let PhysicalPlan::Kv(KvOp::Scan {
        count,
        sync_envelopes,
        surrogate_ceiling,
        ..
    }) = op.child.as_ref()
    else {
        panic!("the gather wraps the envelope scan: {scan:?}");
    };
    assert_eq!(*count, usize::MAX);
    assert!(*sync_envelopes);
    assert_eq!(*surrogate_ceiling, Some(9));
    assert_eq!(tail.limit, Some(2));
    assert!(!tail.is_empty());
}

/// An unlimited, unsorted scan with no layer leaves the rows as they are.
#[test]
fn a_bare_scan_has_an_empty_tail() {
    let (_, tail) = split_kv_scan(&gather(plain_scan(usize::MAX, Vec::new())))
        .expect("split")
        .expect("a plain KV scan read");
    assert!(tail.is_empty());
}

/// A sort key moves to the tail and off the envelope scan.
#[test]
fn a_sort_key_moves_to_the_tail() {
    let sort = vec![SortKeySpec::column("v", true)];
    let (scan, tail) = split_kv_scan(&plain_scan(usize::MAX, sort.clone()))
        .expect("split")
        .expect("a plain KV scan read");
    let PhysicalPlan::Kv(KvOp::Scan { sort_keys, .. }) = &scan else {
        panic!("a bare scan splits to a bare envelope scan: {scan:?}");
    };
    assert!(sort_keys.is_empty());
    assert_eq!(tail.sort_keys, sort);
}

/// An envelope scan is no plain scan read: it keeps its own path.
#[test]
fn an_envelope_scan_does_not_split() {
    let PhysicalPlan::Kv(KvOp::Scan {
        collection,
        filters,
        rls_filters,
        ..
    }) = plain_scan(usize::MAX, Vec::new())
    else {
        panic!("fixture is a KV scan");
    };
    let envelope = PhysicalPlan::Kv(KvOp::Scan {
        collection,
        cursor: Vec::new(),
        count: usize::MAX,
        filters,
        rls_filters,
        projection: Vec::new(),
        computed_columns: Vec::new(),
        match_pattern: None,
        sort_keys: Vec::new(),
        surrogate_ceiling: None,
        system_time: SystemTimeScope::Current,
        sync_envelopes: true,
        include_cursor: false,
    });
    assert!(split_kv_scan(&envelope).expect("split").is_none());
}

/// Unwrapping yields each envelope's row bytes, never its `id`.
#[test]
fn envelopes_unwrap_to_their_rows() {
    let row = msgpack_scan::build_str_map(&[("key", "decoy"), ("v", "a")]);
    let payload = encode_stamped_document_rows(&[StampedRow {
        id: "real".into(),
        data: row.clone(),
        valid_from_ms: i64::MIN,
        valid_until_ms: i64::MAX,
        crdt_bytes: Vec::new(),
    }]);
    let plain = unwrap_envelopes(&payload).expect("unwrap");
    let mut expected = Vec::new();
    msgpack_scan::write_array_header(&mut expected, 1);
    expected.extend_from_slice(&row);
    assert_eq!(plain, expected);
}
