use crate::engine::kv::test_support::row_surrogate;
use crate::engine::kv::{KvPutParams, RegisterIndexParams};

use super::*;

fn now() -> u64 {
    1_000_000
}

fn make_engine() -> KvEngine {
    KvEngine::new(now(), 16, 0.75, 4, 64, 1000, 1024)
}

/// Helper: create a MessagePack-encoded JSON object value.
fn mp_obj(fields: &[(&str, &str)]) -> Vec<u8> {
    let obj: serde_json::Map<String, serde_json::Value> = fields
        .iter()
        .map(|(k, v)| (k.to_string(), serde_json::Value::String(v.to_string())))
        .collect();
    nodedb_types::json_to_msgpack(&serde_json::Value::Object(obj)).unwrap()
}

/// The index key an equality on `'us-east'` probes.
fn us_east_probe() -> Vec<u8> {
    crate::engine::kv::index::kv_probe_key(&nodedb_types::Value::String("us-east".into()))
        .expect("text probes")
}

/// Build the full-visibility, no-filter scan params used by the normalizer.
fn scan_params<'a>(collection: &'a str, count: usize, now_ms: u64) -> KvScanParams<'a> {
    KvScanParams {
        database_id: 0,
        tenant_id: 1,
        collection,
        cursor: &[],
        count,
        now_ms,
        match_pattern: None,
        filter_field: None,
        filter_value: None,
        surrogate_ceiling: None,
    }
}

#[test]
fn scan_for_each_matches_scan() {
    let mut e = make_engine();
    let n = now();
    for i in 0..5u8 {
        e.put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "c",
            key: &[i],
            value: &[i * 10],
            ttl_ms: 0,
            now_ms: n,
            surrogate: row_surrogate(&[i]),
        })
        .expect("a bound row writes");
    }

    let (materialized, _next) = e.scan(scan_params("c", usize::MAX, n));

    let mut streamed: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    e.scan_for_each(scan_params("c", usize::MAX, n), |k, v| {
        streamed.push((k.to_vec(), v.to_vec()));
        Ok(())
    })
    .unwrap();

    // Same order, same keys, same bytes.
    assert_eq!(materialized, streamed);
}

#[test]
fn scan_for_each_respects_count() {
    let mut e = make_engine();
    let n = now();
    for i in 0..10u8 {
        e.put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "c",
            key: &[i],
            value: &[i * 10],
            ttl_ms: 0,
            now_ms: n,
            surrogate: row_surrogate(&[i]),
        })
        .expect("a bound row writes");
    }

    let (materialized, _next) = e.scan(scan_params("c", 3, n));

    let mut streamed: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    e.scan_for_each(scan_params("c", 3, n), |k, v| {
        streamed.push((k.to_vec(), v.to_vec()));
        Ok(())
    })
    .unwrap();

    assert_eq!(materialized.len(), 3);
    assert_eq!(materialized, streamed);
}

#[test]
fn scan_for_each_matches_scan_index_path() {
    let mut e = make_engine();
    let n = now();
    e.register_index(RegisterIndexParams {
        database_id: 0,
        tenant_id: 1,
        collection: "sessions",
        field: "region",
        field_position: 0,
        backfill: false,
        now_ms: n,
    })
    .expect("register index");
    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "sessions",
        key: b"s1",
        value: &mp_obj(&[("region", "us-east")]),
        ttl_ms: 0,
        now_ms: n,
        surrogate: row_surrogate(b"s1"),
    })
    .expect("a bound row writes");
    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "sessions",
        key: b"s2",
        value: &mp_obj(&[("region", "us-east")]),
        ttl_ms: 0,
        now_ms: n,
        surrogate: row_surrogate(b"s2"),
    })
    .expect("a bound row writes");
    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "sessions",
        key: b"s3",
        value: &mp_obj(&[("region", "eu-west")]),
        ttl_ms: 0,
        now_ms: n,
        surrogate: row_surrogate(b"s3"),
    })
    .expect("a bound row writes");

    let probe = us_east_probe();
    let indexed_params = || KvScanParams {
        filter_field: Some("region"),
        filter_value: Some(&probe),
        ..scan_params("sessions", usize::MAX, n)
    };
    let (materialized, _next) = e.scan(indexed_params());
    assert_eq!(
        materialized.len(),
        2,
        "the index path returns both us-east rows"
    );

    let mut streamed: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    e.scan_for_each(indexed_params(), |k, v| {
        streamed.push((k.to_vec(), v.to_vec()));
        Ok(())
    })
    .unwrap();

    assert_eq!(materialized, streamed);
}

#[test]
fn index_scan_pages_through_every_candidate() {
    // An index scan cut at `count` returned an empty cursor, so a
    // caller paging to the end saw only the first page.
    let mut e = make_engine();
    let n = now();
    e.register_index(RegisterIndexParams {
        database_id: 0,
        tenant_id: 1,
        collection: "sessions",
        field: "region",
        field_position: 0,
        backfill: false,
        now_ms: n,
    })
    .expect("register index");
    for i in 0..5u8 {
        let key = [b's', i];
        e.put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "sessions",
            key: &key,
            value: &mp_obj(&[("region", "us-east")]),
            ttl_ms: 0,
            now_ms: n,
            surrogate: row_surrogate(&key),
        })
        .expect("a bound row writes");
    }

    let probe = us_east_probe();
    let mut cursor: Vec<u8> = Vec::new();
    let mut seen: Vec<Vec<u8>> = Vec::new();
    loop {
        let (page, next) = e.scan(KvScanParams {
            cursor: &cursor,
            filter_field: Some("region"),
            filter_value: Some(&probe),
            ..scan_params("sessions", 2, n)
        });
        assert!(page.len() <= 2);
        seen.extend(page.into_iter().map(|(k, _)| k));
        if next.is_empty() {
            break;
        }
        cursor = next;
    }
    assert_eq!(seen.len(), 5);
    seen.sort();
    seen.dedup();
    assert_eq!(seen.len(), 5, "no candidate is read twice");
}

/// Write `key = [value]` for each value in `values` into collection `c`,
/// keyed by the value itself, with an explicit surrogate per row.
fn put_values(e: &mut KvEngine, values: impl Iterator<Item = u8>) {
    for v in values {
        e.put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "c",
            key: &[v],
            value: &[v],
            ttl_ms: 0,
            now_ms: now(),
            surrogate: nodedb_types::Surrogate::new(u32::from(v) + 1),
        })
        .expect("a bound row writes");
    }
}

/// The walk stops at `count` rows the visitor keeps. A refused row does
/// not count, and no row is visited once `count` rows are kept.
#[test]
fn scan_visit_counts_only_the_rows_the_visitor_keeps() {
    let mut e = make_engine();
    put_values(&mut e, 0..40);

    let mut kept: Vec<u8> = Vec::new();
    let mut visited_after_full = 0usize;
    let next = e
        .scan_visit(
            scan_params("c", 3, now()),
            |_k, v, _| -> Result<bool, Infallible> {
                if kept.len() >= 3 {
                    visited_after_full += 1;
                }
                let keep = v[0] >= 30;
                if keep {
                    kept.push(v[0]);
                }
                Ok(keep)
            },
        )
        .expect("the visitor never fails");

    assert_eq!(kept.len(), 3, "three matching rows: {kept:?}");
    assert!(kept.iter().all(|v| *v >= 30), "{kept:?}");
    assert_eq!(
        visited_after_full, 0,
        "the walk stops at the third kept row"
    );

    // Paging from the returned cursor finds the other seven matches.
    let mut rest: Vec<u8> = Vec::new();
    e.scan_visit(
        KvScanParams {
            cursor: &next,
            ..scan_params("c", usize::MAX, now())
        },
        |_k, v, _| -> Result<bool, Infallible> {
            let keep = v[0] >= 30;
            if keep {
                rest.push(v[0]);
            }
            Ok(keep)
        },
    )
    .expect("the visitor never fails");
    let mut all: Vec<u8> = kept.into_iter().chain(rest).collect();
    all.sort_unstable();
    assert_eq!(all, (30..40).collect::<Vec<u8>>());
}

/// A row above the surrogate ceiling never reaches the visitor, so it
/// never counts toward `count`.
#[test]
fn scan_visit_hides_rows_above_the_ceiling_before_the_count() {
    let mut e = make_engine();
    put_values(&mut e, 0..40);

    // Surrogates are `value + 1`, so a ceiling of 5 leaves values 0..5.
    let (rows, _next) = e.scan(KvScanParams {
        surrogate_ceiling: Some(5),
        ..scan_params("c", 5, now())
    });
    let mut values: Vec<u8> = rows.iter().map(|(_, v)| v[0]).collect();
    values.sort_unstable();
    assert_eq!(values, vec![0, 1, 2, 3, 4], "five visible rows, not fewer");
}

/// The index path counts kept rows the same way as the slot walk.
#[test]
fn scan_visit_index_path_counts_only_kept_rows() {
    let mut e = make_engine();
    let n = now();
    e.register_index(RegisterIndexParams {
        database_id: 0,
        tenant_id: 1,
        collection: "sessions",
        field: "region",
        field_position: 0,
        backfill: false,
        now_ms: n,
    })
    .expect("register index");
    for i in 0..10u8 {
        let key = [b's', i];
        e.put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "sessions",
            key: &key,
            value: &mp_obj(&[("region", "us-east")]),
            ttl_ms: 0,
            now_ms: n,
            surrogate: row_surrogate(&key),
        })
        .expect("a bound row writes");
    }

    let probe = us_east_probe();
    let mut kept: Vec<Vec<u8>> = Vec::new();
    e.scan_visit(
        KvScanParams {
            filter_field: Some("region"),
            filter_value: Some(&probe),
            ..scan_params("sessions", 2, n)
        },
        |k, _v, _surrogate| -> Result<bool, Infallible> {
            let keep = k[1] % 2 == 1;
            if keep {
                kept.push(k.to_vec());
            }
            Ok(keep)
        },
    )
    .expect("the visitor never fails");
    assert_eq!(kept.len(), 2, "two odd keys: {kept:?}");
    assert!(kept.iter().all(|k| k[1] % 2 == 1));
}

#[test]
fn scan_for_each_propagates_callback_error() {
    let mut e = make_engine();
    let n = now();
    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "c",
        key: b"k1",
        value: b"v1",
        ttl_ms: 0,
        now_ms: n,
        surrogate: row_surrogate(b"k1"),
    })
    .expect("a bound row writes");
    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "c",
        key: b"k2",
        value: b"v2",
        ttl_ms: 0,
        now_ms: n,
        surrogate: row_surrogate(b"k2"),
    })
    .expect("a bound row writes");

    let mut seen = 0usize;
    let result = e.scan_for_each(scan_params("c", usize::MAX, n), |_k, _v| {
        seen += 1;
        Err(crate::Error::Internal {
            detail: "stop".to_string(),
        })
    });

    assert!(result.is_err());
    // Stops at the first row — does not visit every row.
    assert_eq!(seen, 1);
}
