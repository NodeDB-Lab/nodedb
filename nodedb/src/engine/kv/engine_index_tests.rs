use crate::engine::kv::KvPutParams;
use crate::engine::kv::test_support::row_surrogate;

use super::*;

fn now() -> u64 {
    1_000_000
}

fn make_engine() -> KvEngine {
    KvEngine::new(now(), 16, 0.75, 4, 64, 1000, 1024)
}

fn text(s: &str) -> nodedb_types::Value {
    nodedb_types::Value::String(s.into())
}

/// Helper: create a MessagePack-encoded JSON object value.
fn mp_obj(fields: &[(&str, &str)]) -> Vec<u8> {
    let obj: serde_json::Map<String, serde_json::Value> = fields
        .iter()
        .map(|(k, v)| (k.to_string(), serde_json::Value::String(v.to_string())))
        .collect();
    nodedb_types::json_to_msgpack(&serde_json::Value::Object(obj)).unwrap()
}

#[test]
fn register_index_and_lookup() {
    let mut e = make_engine();
    let n = now();

    // Insert some entries before creating the index.
    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "sessions",
        key: b"s1",
        value: &mp_obj(&[("region", "us-east"), ("status", "active")]),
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
        value: &mp_obj(&[("region", "us-east"), ("status", "inactive")]),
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
        value: &mp_obj(&[("region", "eu-west"), ("status", "active")]),
        ttl_ms: 0,
        now_ms: n,
        surrogate: row_surrogate(b"s3"),
    })
    .expect("a bound row writes");

    // Create index with backfill.
    let backfilled = e
        .register_index(RegisterIndexParams {
            database_id: 0,
            tenant_id: 1,
            collection: "sessions",
            field: "region",
            field_position: 0,
            backfill: true,
            now_ms: n,
        })
        .expect("register index");
    assert_eq!(backfilled, 3);

    // Lookup by indexed field.
    let us_east = e.index_lookup_eq(0, 1, "sessions", "region", &text("us-east"));
    assert_eq!(us_east.len(), 2);
    assert!(us_east.contains(&b"s1".to_vec()));
    assert!(us_east.contains(&b"s2".to_vec()));

    let eu_west = e.index_lookup_eq(0, 1, "sessions", "region", &text("eu-west"));
    assert_eq!(eu_west.len(), 1);
}

#[test]
fn index_maintained_on_put() {
    let mut e = make_engine();
    let n = now();

    // Create index first (no backfill needed — empty collection).
    e.register_index(RegisterIndexParams {
        database_id: 0,
        tenant_id: 1,
        collection: "c",
        field: "status",
        field_position: 0,
        backfill: false,
        now_ms: n,
    })
    .expect("register index");

    // Insert.
    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "c",
        key: b"k1",
        value: &mp_obj(&[("status", "active")]),
        ttl_ms: 0,
        now_ms: n,
        surrogate: row_surrogate(b"k1"),
    })
    .expect("a bound row writes");
    assert_eq!(
        e.index_lookup_eq(0, 1, "c", "status", &text("active"))
            .len(),
        1
    );

    // Update: status changes.
    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "c",
        key: b"k1",
        value: &mp_obj(&[("status", "inactive")]),
        ttl_ms: 0,
        now_ms: n,
        surrogate: row_surrogate(b"k1"),
    })
    .expect("a bound row writes");
    assert!(
        e.index_lookup_eq(0, 1, "c", "status", &text("active"))
            .is_empty()
    );
    assert_eq!(
        e.index_lookup_eq(0, 1, "c", "status", &text("inactive"))
            .len(),
        1
    );
}

#[test]
fn index_cleaned_on_delete() {
    let mut e = make_engine();
    let n = now();

    e.register_index(RegisterIndexParams {
        database_id: 0,
        tenant_id: 1,
        collection: "c",
        field: "region",
        field_position: 0,
        backfill: false,
        now_ms: n,
    })
    .expect("register index");
    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "c",
        key: b"k1",
        value: &mp_obj(&[("region", "us")]),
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
        value: &mp_obj(&[("region", "us")]),
        ttl_ms: 0,
        now_ms: n,
        surrogate: row_surrogate(b"k2"),
    })
    .expect("a bound row writes");

    assert_eq!(e.index_lookup_eq(0, 1, "c", "region", &text("us")).len(), 2);

    e.delete(0, 1, "c", &[b"k1".to_vec()], n);
    assert_eq!(e.index_lookup_eq(0, 1, "c", "region", &text("us")).len(), 1);
}

#[test]
fn zero_index_fast_path() {
    let mut e = make_engine();
    let n = now();

    // No indexes — PUT should work without index overhead.
    assert!(!e.has_indexes(0, 1, "c"));
    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "c",
        key: b"k",
        value: b"raw_value",
        ttl_ms: 0,
        now_ms: n,
        surrogate: row_surrogate(b"k"),
    })
    .expect("a bound row writes");
    assert!(e.get(0, 1, "c", b"k", n).is_some());
    assert_eq!(e.write_amp_ratio(0, 1, "c"), 0.0);
}

#[test]
fn drop_index_clears_entries() {
    let mut e = make_engine();
    let n = now();

    e.register_index(RegisterIndexParams {
        database_id: 0,
        tenant_id: 1,
        collection: "c",
        field: "status",
        field_position: 0,
        backfill: false,
        now_ms: n,
    })
    .expect("register index");
    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "c",
        key: b"k1",
        value: &mp_obj(&[("status", "active")]),
        ttl_ms: 0,
        now_ms: n,
        surrogate: row_surrogate(b"k1"),
    })
    .expect("a bound row writes");
    assert_eq!(e.index_count(0, 1, "c"), 1);

    let dropped = e.drop_index(0, 1, "c", "status");
    assert_eq!(dropped, 1);
    assert_eq!(e.index_count(0, 1, "c"), 0);
    assert!(
        e.index_lookup_eq(0, 1, "c", "status", &text("active"))
            .is_empty()
    );
}

#[test]
fn write_amp_tracking() {
    let mut e = make_engine();
    let n = now();

    e.register_index(RegisterIndexParams {
        database_id: 0,
        tenant_id: 1,
        collection: "c",
        field: "a",
        field_position: 0,
        backfill: false,
        now_ms: n,
    })
    .expect("register index");
    e.register_index(RegisterIndexParams {
        database_id: 0,
        tenant_id: 1,
        collection: "c",
        field: "b",
        field_position: 1,
        backfill: false,
        now_ms: n,
    })
    .expect("register index");

    for i in 0..10u32 {
        let k = format!("k{i}");
        e.put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "c",
            key: k.as_bytes(),
            value: &mp_obj(&[("a", "x"), ("b", "y")]),
            ttl_ms: 0,
            now_ms: n,
            surrogate: row_surrogate(k.as_bytes()),
        })
        .expect("a bound row writes");
    }

    // 10 PUTs, 2 indexes each = write amp ratio of 2.0.
    let ratio = e.write_amp_ratio(0, 1, "c");
    assert!((ratio - 2.0).abs() < f64::EPSILON);
}
