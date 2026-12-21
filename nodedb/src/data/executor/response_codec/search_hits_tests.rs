use super::*;
use nodedb_types::Value;
use std::collections::HashMap;

fn bare_doc(pairs: Vec<(&str, Value)>) -> Vec<u8> {
    let map = pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect();
    nodedb_types::value_to_msgpack(&Value::Object(map)).unwrap()
}

/// Decode a bare msgpack array of bare row maps into per-row column maps.
fn decode_rows(out: &[u8]) -> Vec<HashMap<String, Value>> {
    match nodedb_types::value_from_msgpack(out) {
        Ok(Value::Array(rows)) => rows
            .into_iter()
            .map(|r| match r {
                Value::Object(m) => m,
                other => panic!("expected row map, got {other:?}"),
            })
            .collect(),
        other => panic!("expected row array, got {other:?}"),
    }
}

/// A vector-family hit in the Data-Plane wire shape (bare `#[msgpack(map)]`).
/// `id` is the `HybridFusionKey` wire string: an 8-hex-char storage key
/// for a bound hit, matching `test_storage_key`.
#[derive(zerompk::ToMessagePack)]
#[msgpack(map)]
struct TestHit {
    id: String,
    distance: f32,
    doc_id: Option<String>,
    body: Option<Vec<u8>>,
}

/// Render surrogate `n` as the 8-hex-char storage key text a bound
/// `HybridFusionKey` carries on the wire.
fn test_storage_key(n: u32) -> String {
    nodedb_types::StorageKey::for_surrogate(nodedb_types::Surrogate::new(n)).to_string()
}

#[test]
fn vector_hits_merge_body_and_surface_metadata() {
    let body = bare_doc(vec![
        ("id", Value::String("r0".into())),
        ("tag", Value::String("keep".into())),
    ]);
    let input = zerompk::to_msgpack_vec(&vec![TestHit {
        id: test_storage_key(7),
        distance: 0.5,
        doc_id: None,
        body: Some(body),
    }])
    .unwrap();

    // Body carries `id`, so the resolver is not consulted.
    let rows = decode_rows(&flatten_vector_hits_to_relational_rows(&input, |_| None).unwrap());
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.get("id"), Some(&Value::String("r0".into())));
    assert_eq!(row.get("tag"), Some(&Value::String("keep".into())));
    assert_eq!(row.get("distance"), Some(&Value::Float(0.5f32 as f64)));
    assert_eq!(row.get("_surrogate"), Some(&Value::Integer(7)));
}

#[test]
fn body_less_vector_hit_resolves_surrogate_to_user_pk() {
    // Sparse / multivec hit: no body → `id` comes from the PK resolver, not
    // the raw surrogate.
    let input = zerompk::to_msgpack_vec(&vec![TestHit {
        id: test_storage_key(42),
        distance: 1.25,
        doc_id: None,
        body: None,
    }])
    .unwrap();

    let rows = decode_rows(
        &flatten_vector_hits_to_relational_rows(&input, |s| Some(format!("pk-{s}"))).unwrap(),
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("id"), Some(&Value::String("pk-42".into())));
    assert_eq!(rows[0].get("_surrogate"), Some(&Value::Integer(42)));
    assert_eq!(rows[0].get("distance"), Some(&Value::Float(1.25)));
}

#[test]
fn body_less_vector_hit_falls_back_to_surrogate_when_unresolved() {
    let input = zerompk::to_msgpack_vec(&vec![TestHit {
        id: test_storage_key(9),
        distance: 0.0,
        doc_id: None,
        body: None,
    }])
    .unwrap();

    let rows = decode_rows(&flatten_vector_hits_to_relational_rows(&input, |_| None).unwrap());
    assert_eq!(rows[0].get("id"), Some(&Value::Integer(9)));
}

#[test]
fn hybrid_hits_resolve_doc_id_to_user_pk() {
    // Hybrid hit: bare map with a hex `doc_id` and a dynamic score alias.
    let hit = Value::Object(
        [
            ("doc_id".to_string(), Value::String("0000000a".into())),
            ("score".to_string(), Value::Float(0.9)),
        ]
        .into_iter()
        .collect(),
    );
    let input = nodedb_types::value_to_msgpack(&Value::Array(vec![hit])).unwrap();

    let rows = decode_rows(
        &flatten_hybrid_hits_to_relational_rows(&input, |hex| {
            (hex == "0000000a").then(|| "doc-ten".to_string())
        })
        .unwrap(),
    );
    assert_eq!(rows.len(), 1);
    // doc_id resolved and injected as `id`; the score alias is preserved.
    assert_eq!(rows[0].get("id"), Some(&Value::String("doc-ten".into())));
    assert_eq!(rows[0].get("score"), Some(&Value::Float(0.9)));
    assert_eq!(
        rows[0].get("doc_id"),
        Some(&Value::String("0000000a".into()))
    );
}

#[test]
fn hybrid_hits_merge_body_fields_without_overwriting_score() {
    let doc = bare_doc(vec![
        ("id", Value::Integer(42)),
        ("title", Value::String("consensus".into())),
        ("body", Value::String("full text".into())),
        ("score", Value::Float(999.0)),
    ]);
    let hit = Value::Object(
        [
            ("doc_id".to_string(), Value::String("0000002a".into())),
            ("score".to_string(), Value::Float(0.75)),
            ("body".to_string(), Value::Bytes(doc)),
        ]
        .into_iter()
        .collect(),
    );
    let input = nodedb_types::value_to_msgpack(&Value::Array(vec![hit])).unwrap();

    let rows = decode_rows(
        &flatten_hybrid_hits_to_relational_rows(&input, |_| Some("fallback".into())).unwrap(),
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("id"), Some(&Value::Integer(42)));
    assert_eq!(
        rows[0].get("title"),
        Some(&Value::String("consensus".into()))
    );
    assert_eq!(
        rows[0].get("body"),
        Some(&Value::String("full text".into()))
    );
    assert_eq!(rows[0].get("score"), Some(&Value::Float(0.75)));
}

fn hit(surrogate: u32, body: Option<Vec<u8>>) -> TestHit {
    TestHit {
        id: test_storage_key(surrogate),
        distance: 0.1,
        doc_id: None,
        body,
    }
}

/// Only the hits the flatten names from the resolver are listed: a body
/// with an `id` is left out, a body without one and no body are listed.
#[test]
fn vector_hit_surrogates_lists_the_hits_the_flatten_resolves() {
    let input = zerompk::to_msgpack_vec(&vec![
        hit(9, Some(bare_doc(vec![("id", Value::String("r9".into()))]))),
        hit(5, Some(bare_doc(vec![("tag", Value::String("t".into()))]))),
        TestHit {
            id: "__local_3".into(),
            distance: 0.2,
            doc_id: None,
            body: None,
        },
        hit(4, None),
    ])
    .unwrap();
    assert_eq!(vector_hit_surrogates(&input), vec![5, 4]);
    assert!(vector_hit_surrogates(b"not msgpack hits").is_empty());

    // The flatten asks the resolver for exactly the listed surrogates.
    let asked = std::cell::RefCell::new(Vec::new());
    flatten_vector_hits_to_relational_rows(&input, |s| {
        asked.borrow_mut().push(s);
        None
    })
    .unwrap();
    assert_eq!(asked.into_inner(), vec![5, 4]);
}

/// A truncated stored body is corruption: the flatten refuses it, and
/// `vector_hit_surrogates` asks no key for it.
#[test]
fn a_truncated_body_fails_the_flatten() {
    let mut body = bare_doc(vec![("tag", Value::String("keep".into()))]);
    body.truncate(body.len() - 2);
    let input = zerompk::to_msgpack_vec(&vec![hit(6, Some(body))]).unwrap();
    assert!(vector_hit_surrogates(&input).is_empty());
    let err = flatten_vector_hits_to_relational_rows(&input, |_| Some("resolved".into()))
        .expect_err("a truncated body fails the flatten");
    assert!(
        matches!(err, crate::Error::Serialization { .. }),
        "corruption is a serialization error: {err:?}"
    );
}

/// An `id` key after a nested map value is still found.
#[test]
fn an_id_after_a_nested_map_is_detected() {
    let nested = Value::Object(
        [("inner".to_string(), Value::Integer(1))]
            .into_iter()
            .collect(),
    );
    // A fixmap of two pairs, written by hand so `meta` precedes `id`.
    let mut body = vec![0x82u8];
    for (key, value) in [("meta", nested), ("id", Value::String("r7".into()))] {
        body.extend(nodedb_types::value_to_msgpack(&Value::String(key.into())).unwrap());
        body.extend(nodedb_types::value_to_msgpack(&value).unwrap());
    }
    assert!(!body_needs_resolved_key(Some(body.as_slice())));
    let without_id = bare_doc(vec![("x", Value::Integer(1))]);
    assert!(body_needs_resolved_key(Some(without_id.as_slice())));
    assert!(body_needs_resolved_key(None));

    let input = zerompk::to_msgpack_vec(&vec![hit(7, Some(body))]).unwrap();
    assert!(vector_hit_surrogates(&input).is_empty());
    let rows = decode_rows(
        &flatten_vector_hits_to_relational_rows(&input, |_| Some("resolved".into())).unwrap(),
    );
    assert_eq!(rows[0].get("id"), Some(&Value::String("r7".into())));
}

#[test]
fn hybrid_hit_surrogates_skips_the_headless_sentinel() {
    let hit = |doc_id: &str| {
        Value::Object(
            [
                ("doc_id".to_string(), Value::String(doc_id.into())),
                ("score".to_string(), Value::Float(0.5)),
            ]
            .into_iter()
            .collect(),
        )
    };
    let input = nodedb_types::value_to_msgpack(&Value::Array(vec![
        hit("0000000a"),
        hit("__local_2"),
        hit("0000000b"),
    ]))
    .unwrap();
    assert_eq!(hybrid_hit_surrogates(&input), vec![10, 11]);
}

/// A native body flattens to the row its plain form flattens to and
/// names its own `id`. A plain array field stays an array. A malformed
/// native body fails the flatten.
#[test]
fn a_native_body_flattens_as_its_plain_form() {
    let fields = vec![
        ("id", Value::String("r1".into())),
        ("price", Value::Decimal("12.50".parse().unwrap())),
        (
            "uid",
            Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
        ),
        (
            "seen",
            Value::DateTime(nodedb_types::NdbDateTime::from_micros(
                1_700_000_000_000_000,
            )),
        ),
        (
            "meta",
            Value::Object(HashMap::from([("k".to_owned(), Value::Integer(1))])),
        ),
        (
            "tags",
            Value::Array(vec![Value::Integer(7), Value::String("x".into())]),
        ),
    ];
    let typed = Value::Object(
        fields
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect(),
    );
    let native = zerompk::to_msgpack_vec(&typed).unwrap();
    let input = zerompk::to_msgpack_vec(&vec![hit(3, Some(native))]).unwrap();
    assert!(vector_hit_surrogates(&input).is_empty());
    let rows = decode_rows(&flatten_vector_hits_to_relational_rows(&input, |_| None).unwrap());
    let plain_input = zerompk::to_msgpack_vec(&vec![hit(3, Some(bare_doc(fields)))]).unwrap();
    let plain_rows =
        decode_rows(&flatten_vector_hits_to_relational_rows(&plain_input, |_| None).unwrap());
    assert_eq!(rows, plain_rows);
    assert_eq!(rows[0].get("id"), Some(&Value::String("r1".into())));
    assert_eq!(
        rows[0].get("tags"),
        Some(&Value::Array(vec![
            Value::Integer(7),
            Value::String("x".into())
        ]))
    );

    let malformed = vec![0x92, 0x07, 0x81, 0xa1, b'a', 0x92, 0x63, 0x01];
    let input = zerompk::to_msgpack_vec(&vec![hit(4, Some(malformed))]).unwrap();
    assert!(matches!(
        flatten_vector_hits_to_relational_rows(&input, |_| None),
        Err(crate::Error::Serialization { .. })
    ));
}
