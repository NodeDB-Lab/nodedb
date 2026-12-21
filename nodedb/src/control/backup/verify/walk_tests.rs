use std::collections::HashMap;

use nodedb_types::Value;
use nodedb_types::surrogate::Surrogate;

use super::*;
use crate::engine::graph::edge_store::{EdgeValuePayload, versioned_edge_key};

const TENANT: u64 = 3;

fn tallies(snap: &TenantDataSnapshot, binds: &[(&str, u32, &[u8])]) -> Tallies {
    let shapes = Shapes::new();
    let binds = BindIndex::new(binds.iter().copied());
    let walk = Walk {
        tenant_id: TENANT,
        database_id: DatabaseId::DEFAULT,
        shapes: &shapes,
        binds: &binds,
        kek: None,
    };
    let mut tallies = Tallies::new();
    walk.snapshot(snap, &mut |row| {
        tallies
            .entry((row.collection, row.part))
            .or_default()
            .add(&row.hash);
    })
    .expect("walk");
    tallies
}

/// One live version of a `people` row at system time 100.
fn doc(surrogate: u32, city: &str) -> (String, Vec<u8>) {
    let body = Value::Object(HashMap::from([(
        "city".to_string(),
        Value::String(city.into()),
    )]));
    let body = nodedb_types::value_to_msgpack(&body).expect("encode");
    (
        format!("0:{TENANT}:people:{surrogate:08x}\x00{:020}", 100),
        crate::engine::sparse::btree_versioned::encode_value(
            crate::engine::sparse::btree_versioned::TAG_LIVE,
            i64::MIN,
            i64::MAX,
            &body,
        ),
    )
}

fn edge(src: &str, dst: &str, system_from: i64) -> (String, Vec<u8>) {
    let key = versioned_edge_key("people", src, "knows", dst, system_from).expect("key");
    let value = EdgeValuePayload::new(system_from, i64::MAX, b"props".to_vec())
        .encode()
        .expect("payload");
    (key, value)
}

fn vectors(rows: Vec<(u32, Vec<f32>, Option<Surrogate>)>) -> (String, Vec<u8>) {
    (
        format!("0:{TENANT}:people:emb"),
        zerompk::to_msgpack_vec(&rows).expect("encode"),
    )
}

/// The source and the restored destination hold the same rows under other
/// surrogates, other system times and in another order. Every part's tally
/// agrees.
#[test]
fn the_digest_ignores_order_surrogates_and_system_time() {
    let source = TenantDataSnapshot {
        documents_versioned: vec![doc(0x2a, "paris"), doc(0x2b, "rome")],
        edges: vec![edge("alice", "bob", 100)],
        vectors: vec![vectors(vec![
            (0, vec![1.0, 0.0], Some(Surrogate::new(0x2a))),
            (1, vec![0.0, 1.0], Some(Surrogate::new(0x2b))),
        ])],
        ..Default::default()
    };
    let source_binds: [(&str, u32, &[u8]); 2] =
        [("people", 0x2a, b"alice"), ("people", 0x2b, b"bob")];
    let restored = TenantDataSnapshot {
        documents_versioned: vec![doc(0x91, "rome"), doc(0x90, "paris")],
        edges: vec![edge("alice", "bob", 9_999)],
        vectors: vec![vectors(vec![
            (7, vec![0.0, 1.0], Some(Surrogate::new(0x91))),
            (3, vec![1.0, 0.0], Some(Surrogate::new(0x90))),
        ])],
        ..Default::default()
    };
    let restored_binds: [(&str, u32, &[u8]); 2] =
        [("people", 0x90, b"alice"), ("people", 0x91, b"bob")];

    let expected = tallies(&source, &source_binds);
    assert_eq!(expected.len(), 3, "documents, edges and vectors");
    assert_eq!(expected, tallies(&restored, &restored_binds));
}

/// A row whose value or identity changes changes its part's digest.
#[test]
fn the_digest_sees_a_changed_row() {
    let binds: [(&str, u32, &[u8]); 2] = [("people", 0x2a, b"alice"), ("people", 0x2b, b"bob")];
    let base = TenantDataSnapshot {
        documents_versioned: vec![doc(0x2a, "paris"), doc(0x2b, "rome")],
        ..Default::default()
    };
    let moved = TenantDataSnapshot {
        documents_versioned: vec![doc(0x2a, "paris"), doc(0x2b, "oslo")],
        ..Default::default()
    };
    let swapped = TenantDataSnapshot {
        documents_versioned: vec![doc(0x2a, "rome"), doc(0x2b, "paris")],
        ..Default::default()
    };
    let base_tallies = tallies(&base, &binds);
    assert_ne!(base_tallies, tallies(&moved, &binds));
    assert_ne!(base_tallies, tallies(&swapped, &binds));
}
