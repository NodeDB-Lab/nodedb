// SPDX-License-Identifier: BUSL-1.1

use super::*;
use crate::engine::sparse::btree_versioned::value::{VersionedIndexEntry, VersionedPut};

fn test_engine() -> (tempfile::TempDir, SparseEngine) {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = SparseEngine::open(&dir.path().join("sparse.redb")).expect("open sparse");
    (dir, engine)
}

#[test]
fn bounded_forward_and_reverse_respect_bounds_tombstones_cutoff_and_break() {
    let (_dir, engine) = test_engine();
    let keys = [
        (
            StorageKey::for_surrogate(nodedb_types::Surrogate::new(1)),
            "n:00000000000000018000",
            1,
        ),
        (
            StorageKey::for_surrogate(nodedb_types::Surrogate::new(2)),
            "n:00000000000000028000",
            2,
        ),
        (
            StorageKey::for_surrogate(nodedb_types::Surrogate::new(3)),
            "n:00000000000000038000",
            3,
        ),
        (
            StorageKey::for_surrogate(nodedb_types::Surrogate::new(4)),
            "n:00000000000000048000",
            4,
        ),
    ];
    for (doc_id, value, sys_from) in keys {
        engine
            .versioned_put(VersionedPut {
                database_id: 0,
                tenant: 0,
                coll: "items",
                doc_id: &doc_id,
                sys_from,
                valid_from_ms: 0,
                valid_until_ms: i64::MAX,
                body: b"{}",
            })
            .expect("put doc");
        engine
            .versioned_index_put(VersionedIndexEntry {
                database_id: 0,
                tenant: 0,
                coll: "items",
                field: "x",
                value,
                doc_id: &doc_id,
                sys_from,
            })
            .expect("put idx");
    }
    // Tombstone doc 3 at sys_from = 10.
    engine
        .versioned_index_tombstone(VersionedIndexEntry {
            database_id: 0,
            tenant: 0,
            coll: "items",
            field: "x",
            value: "n:00000000000000038000",
            doc_id: &StorageKey::for_surrogate(nodedb_types::Surrogate::new(3)),
            sys_from: 10,
        })
        .expect("tombstone doc 3");

    // Forward inclusive [1, 4] at current state skips tombstoned doc 3.
    let mut fwd = Vec::new();
    engine
        .versioned_index_range_bounded(
            VersionedIndexBounded {
                database_id: 0,
                tenant: 0,
                coll: "items",
                field: "x",
                lower: Some(("n:00000000000000018000", true)),
                upper: Some(("n:00000000000000048000", true)),
                ascending: true,
                sys_cutoff: None,
            },
            |k| {
                fwd.push(k.surrogate().as_u32());
                Ok(ControlFlow::Continue(()))
            },
        )
        .expect("fwd bounded");
    assert_eq!(fwd, vec![1, 2, 4]);

    // Reverse exclusive (1, 4) at sys_cutoff = 5 still sees doc 3 live.
    let mut rev = Vec::new();
    engine
        .versioned_index_range_bounded(
            VersionedIndexBounded {
                database_id: 0,
                tenant: 0,
                coll: "items",
                field: "x",
                lower: Some(("n:00000000000000018000", false)),
                upper: Some(("n:00000000000000048000", false)),
                ascending: false,
                sys_cutoff: Some(5),
            },
            |k| {
                rev.push(k.surrogate().as_u32());
                Ok(ControlFlow::Continue(()))
            },
        )
        .expect("rev bounded");
    assert_eq!(rev, vec![3, 2]);

    // Reverse with early Break(()) stops after 1 item.
    let mut early = Vec::new();
    engine
        .versioned_index_range_bounded(
            VersionedIndexBounded {
                database_id: 0,
                tenant: 0,
                coll: "items",
                field: "x",
                lower: None,
                upper: None,
                ascending: false,
                sys_cutoff: None,
            },
            |k| {
                early.push(k.surrogate().as_u32());
                Ok(ControlFlow::Break(()))
            },
        )
        .expect("rev early stop");
    assert_eq!(early, vec![4]);
}

#[test]
fn reversed_bounds_and_domain_clamping_isolate_types() {
    let (_dir, engine) = test_engine();
    let doc_b = StorageKey::for_surrogate(nodedb_types::Surrogate::new(1));
    let doc_n = StorageKey::for_surrogate(nodedb_types::Surrogate::new(2));
    let doc_s = StorageKey::for_surrogate(nodedb_types::Surrogate::new(3));
    for (doc_id, val) in [
        (doc_b, "b:1"),
        (doc_n, "n:c0000000000000008000"),
        (doc_s, "s:hello"),
    ] {
        engine
            .versioned_index_put(VersionedIndexEntry {
                database_id: 0,
                tenant: 0,
                coll: "mix",
                field: "v",
                value: val,
                doc_id: &doc_id,
                sys_from: 1,
            })
            .expect("put");
    }

    // Reversed range returns empty immediately.
    let mut rev = Vec::new();
    engine
        .versioned_index_range_bounded(
            VersionedIndexBounded {
                database_id: 0,
                tenant: 0,
                coll: "mix",
                field: "v",
                lower: Some(("n:d0000000000000008000", true)),
                upper: Some(("n:c0000000000000008000", true)),
                ascending: true,
                sys_cutoff: None,
            },
            |k| {
                rev.push(k.surrogate().as_u32());
                Ok(ControlFlow::Continue(()))
            },
        )
        .expect("reversed");
    assert!(rev.is_empty());

    // Single-sided numeric upper bound excludes bool.
    let mut lt = Vec::new();
    engine
        .versioned_index_range_bounded(
            VersionedIndexBounded {
                database_id: 0,
                tenant: 0,
                coll: "mix",
                field: "v",
                lower: None,
                upper: Some(("n:d0000000000000008000", false)),
                ascending: true,
                sys_cutoff: None,
            },
            |k| {
                lt.push(k.surrogate().as_u32());
                Ok(ControlFlow::Continue(()))
            },
        )
        .expect("lt");
    assert_eq!(lt, vec![2]);

    // Single-sided numeric lower bound excludes string.
    let mut gt = Vec::new();
    engine
        .versioned_index_range_bounded(
            VersionedIndexBounded {
                database_id: 0,
                tenant: 0,
                coll: "mix",
                field: "v",
                lower: Some(("n:b0000000000000008000", false)),
                upper: None,
                ascending: true,
                sys_cutoff: None,
            },
            |k| {
                gt.push(k.surrogate().as_u32());
                Ok(ControlFlow::Continue(()))
            },
        )
        .expect("gt");
    assert_eq!(gt, vec![2]);
}

#[test]
fn legacy_migration_preserves_text_looks_like_number_or_prefix() {
    for raw in ["123", "007", "true", "s:foo"] {
        let key = format!("0:1:c:f:{raw}:00000001\x0000000000000000000001");
        let rewritten =
            rewrite_legacy_index_key(&key, false, &|entry| Value::String(entry.value.to_string()))
                .expect("rewritten");
        assert_eq!(
            rewritten,
            format!("0:1:c:f:s:{raw}\x01:00000001\x0000000000000000000001")
        );
    }
}

/// The texts `versioned_index_range_bounded` visits, by value.
fn texts_in(
    engine: &SparseEngine,
    texts: &[&str],
    lower: Option<(&str, bool)>,
    upper: Option<(&str, bool)>,
    ascending: bool,
) -> Vec<String> {
    let encode = |bound: Option<(&str, bool)>| bound.map(|(v, inc)| (encode_text(v), inc));
    let (lower, upper) = (encode(lower), encode(upper));
    let mut seen = Vec::new();
    engine
        .versioned_index_range_bounded(
            VersionedIndexBounded {
                database_id: 0,
                tenant: 0,
                coll: "c",
                field: "s",
                lower: lower.as_ref().map(|(v, inc)| (v.as_str(), *inc)),
                upper: upper.as_ref().map(|(v, inc)| (v.as_str(), *inc)),
                ascending,
                sys_cutoff: None,
            },
            |k| {
                seen.push(texts[k.surrogate().as_u32() as usize].to_string());
                Ok(ControlFlow::Continue(()))
            },
        )
        .expect("range");
    seen
}

/// A text that starts another one keeps its place in the order and in a
/// range, whatever character follows it.
#[test]
fn text_ranges_hold_a_value_that_starts_the_bound() {
    let (_dir, engine) = test_engine();
    let texts = ["a1", "a", "b", "a b", "aa", "a-1", "", "a:", "a!"];
    for (at, text) in texts.iter().enumerate() {
        engine
            .versioned_index_put(VersionedIndexEntry {
                database_id: 0,
                tenant: 0,
                coll: "c",
                field: "s",
                value: &encode_text(text),
                doc_id: &StorageKey::for_surrogate(nodedb_types::Surrogate::new(at as u32)),
                sys_from: 1,
            })
            .expect("put");
    }
    let mut sorted: Vec<&str> = texts.to_vec();
    sorted.sort_unstable();
    assert_eq!(texts_in(&engine, &texts, None, None, true), sorted);
    let reversed: Vec<&str> = sorted.iter().rev().copied().collect();
    assert_eq!(texts_in(&engine, &texts, None, None, false), reversed);
    for bound in texts {
        for inclusive in [false, true] {
            let below: Vec<&str> = sorted
                .iter()
                .copied()
                .filter(|t| *t < bound || (inclusive && *t == bound))
                .collect();
            let above: Vec<&str> = sorted
                .iter()
                .copied()
                .filter(|t| *t > bound || (inclusive && *t == bound))
                .collect();
            assert_eq!(
                texts_in(&engine, &texts, None, Some((bound, inclusive)), true),
                below,
                "up to {bound:?}, inclusive {inclusive}"
            );
            assert_eq!(
                texts_in(&engine, &texts, Some((bound, inclusive)), None, true),
                above,
                "from {bound:?}, inclusive {inclusive}"
            );
        }
    }
}

/// A store of format 2 filed a number under its nearest `f64` with a distance,
/// a decimal as text, and a text with no end mark. Each entry moves to the key
/// a lookup of the current format asks for, once.
#[test]
fn a_store_of_format_2_moves_to_the_current_keys() {
    let (_dir, engine) = test_engine();
    let decimal: Value = Value::Decimal("1.10".parse().expect("decimal"));
    let rows = [
        ("s:a", Value::String("a".into())),
        ("s:a b", Value::String("a b".into())),
        ("s:n:7", Value::String("n:7".into())),
        ("s:1.10", decimal),
        ("b:1", Value::Bool(true)),
        ("n:c0140000000000008000", Value::Integer(5)),
        ("n:c0040000000000008000", Value::Float(2.5)),
        ("n:3fffffffffffffff8000", Value::Integer(-2)),
        ("n:c3400000000000008001", Value::Integer((1 << 53) + 1)),
        ("n:c3e00000000000007fff", Value::Integer(i64::MAX)),
    ];
    let key_of = |at: usize| StorageKey::for_surrogate(nodedb_types::Surrogate::new(at as u32));
    for (at, (old, _)) in rows.iter().enumerate() {
        engine
            .versioned_index_put(VersionedIndexEntry {
                database_id: 0,
                tenant: 0,
                coll: "c",
                field: "f",
                value: old,
                doc_id: &key_of(at),
                sys_from: 1,
            })
            .expect("put");
    }
    let txn = engine.db.begin_write().expect("txn");
    txn.open_table(INDEXES_VERSIONED)
        .expect("table")
        .insert(INDEX_FORMAT_VERSION_KEY, b"2".as_slice())
        .expect("version");
    txn.commit().expect("commit");

    let typed = |entry: LegacyIndexEntry<'_>| {
        let stored = &rows[entry.doc_id.surrogate().as_u32() as usize].1;
        match stored {
            Value::Bool(_) => Value::Bool(entry.value == "true"),
            Value::Integer(_) => Value::Integer(entry.value.parse().expect("integer")),
            Value::Float(_) => Value::Float(entry.value.parse().expect("float")),
            Value::Decimal(_) => Value::Decimal(entry.value.parse().expect("decimal")),
            _ => Value::String(entry.value.to_string()),
        }
    };
    engine.migrate_indexes_in_place(typed).expect("migrate");
    assert!(!engine.index_format_needs_rebuild().expect("version"));
    // A second start leaves the keys alone.
    engine.migrate_indexes_in_place(typed).expect("again");
    for (at, (old, value)) in rows.iter().enumerate() {
        let key = encode_index_value(value).expect("key");
        let found = engine
            .versioned_index_lookup_as_of(0, 0, "c", "f", &key, None)
            .expect("lookup");
        assert_eq!(found, [key_of(at)], "{old}");
    }
}
