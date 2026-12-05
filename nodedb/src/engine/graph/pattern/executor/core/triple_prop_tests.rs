// SPDX-License-Identifier: BUSL-1.1

use crate::engine::graph::pattern::ast::ComparisonOp;
use crate::engine::graph::pattern::compiler::parse;
use crate::engine::graph::pattern::executor::core::MatchExecCtx;
use crate::engine::graph::pattern::executor::core::triple::tests::{
    make_csr, make_sparse, props_for, put_node_doc, s,
};
use crate::engine::graph::pattern::executor::expansion;
use crate::engine::graph::pattern::executor::late_tail::execute_and_finish;
use crate::engine::graph::pattern::executor::predicates::{
    PropertyLookup, check_property_for_test as check,
};
use nodedb_types::Value;

fn obj(pairs: &[(&str, Value)]) -> Value {
    let mut map = std::collections::HashMap::new();
    for (k, v) in pairs {
        map.insert(k.to_string(), v.clone());
    }
    Value::Object(map)
}

#[test]
fn property_equals_filters_by_stored_document() {
    let (mut csr, store, _dir) = make_csr(&[("alice", "KNOWS", "carol"), ("bob", "KNOWS", "dave")]);
    let (sparse, _sdir) = make_sparse();
    csr.set_node_surrogate("col", "alice", nodedb_types::Surrogate::new(1));
    csr.set_node_surrogate("col", "bob", nodedb_types::Surrogate::new(2));
    let props = props_for(&sparse, &csr);
    put_node_doc(
        &sparse,
        nodedb_types::Surrogate::new(1),
        obj(&[("age", Value::Integer(30))]),
    );
    put_node_doc(
        &sparse,
        nodedb_types::Surrogate::new(2),
        obj(&[("age", Value::Integer(25))]),
    );

    let query = parse("MATCH (a)-[:KNOWS]->(b) IN 'col' WHERE a.age = '30' RETURN a, b").unwrap();
    let rows = execute_and_finish(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .unwrap();

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["a"], s("alice"));
    assert_eq!(rows[0]["b"], s("carol"));
}

#[test]
fn versioned_node_documents_split_at_an_ordinal_cut_inside_one_millisecond() {
    use crate::engine::graph::pattern::executor::DocumentCut;
    use crate::engine::sparse::btree_versioned::VersionedPut;

    let (mut csr, store, _dir) = make_csr(&[("alice", "KNOWS", "carol")]);
    let (sparse, _sdir) = make_sparse();
    csr.set_node_surrogate("col", "alice", nodedb_types::Surrogate::new(1));
    let ms = 1_700_000_000_123_i64;
    let before = ms * nodedb_types::NANOS_PER_MS + 1;
    let cut = before + 1;
    let after = cut + 1;
    assert_eq!(
        nodedb_types::ordinal_to_ms(before),
        nodedb_types::ordinal_to_ms(after)
    );
    let key = nodedb_types::StorageKey::for_surrogate(nodedb_types::Surrogate::new(1));
    for (sys_from, role) in [(before, "admin"), (after, "user")] {
        let body =
            nodedb_types::value_to_msgpack(&obj(&[("role", Value::String(role.into()))])).unwrap();
        sparse
            .versioned_put(VersionedPut {
                database_id: 0,
                tenant: 1,
                coll: "col",
                doc_id: &key,
                sys_from,
                valid_from_ms: i64::MIN,
                valid_until_ms: i64::MAX,
                body: &body,
            })
            .unwrap();
    }

    let query = parse("MATCH (a)-[:KNOWS]->(b) IN 'col' WHERE a.role = 'admin' RETURN a").unwrap();
    let admins_at = |system_as_of: Option<i64>| -> usize {
        let props = PropertyLookup {
            document_cut: DocumentCut::Versioned {
                system_as_of,
                valid_at_ms: None,
            },
            ..props_for(&sparse, &csr)
        };
        execute_and_finish(
            &query,
            MatchExecCtx {
                csr: &csr,
                edge_store: &store,
                frontier_bitmap: None,
                is_remote_node: None,
                varlen_caps: expansion::VarLenCaps::default(),
                props: &props,
                overlay: None,
            },
        )
        .unwrap()
        .len()
    };
    assert_eq!(admins_at(Some(cut)), 1);
    assert_eq!(admins_at(Some(after)), 0);
    assert_eq!(admins_at(None), 0);
}

#[test]
fn property_equals_no_match_returns_empty() {
    let (mut csr, store, _dir) = make_csr(&[("alice", "KNOWS", "carol")]);
    let (sparse, _sdir) = make_sparse();
    csr.set_node_surrogate("col", "alice", nodedb_types::Surrogate::new(1));
    let props = props_for(&sparse, &csr);
    put_node_doc(
        &sparse,
        nodedb_types::Surrogate::new(1),
        obj(&[("age", Value::Integer(30))]),
    );

    let query = parse("MATCH (a)-[:KNOWS]->(b) IN 'col' WHERE a.age = '99' RETURN a, b").unwrap();
    let rows = execute_and_finish(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .unwrap();
    assert!(rows.is_empty());
}

#[test]
fn property_predicate_excludes_node_without_document() {
    let (mut csr, store, _dir) = make_csr(&[("alice", "KNOWS", "carol"), ("bob", "KNOWS", "dave")]);
    let (sparse, _sdir) = make_sparse();
    csr.set_node_surrogate("col", "alice", nodedb_types::Surrogate::new(1));
    csr.set_node_surrogate("col", "bob", nodedb_types::Surrogate::new(2));
    let props = props_for(&sparse, &csr);
    put_node_doc(
        &sparse,
        nodedb_types::Surrogate::new(1),
        obj(&[("age", Value::Integer(30))]),
    );

    let query = parse("MATCH (a)-[:KNOWS]->(b) IN 'col' WHERE a.age >= '20' RETURN a, b").unwrap();
    let rows = execute_and_finish(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["a"], s("alice"));
}

#[test]
fn property_predicate_without_collection_is_bad_request() {
    let (csr, store, _dir) = make_csr(&[("alice", "KNOWS", "carol")]);
    let (sparse, _sdir) = make_sparse();
    let props = PropertyLookup {
        sparse: &sparse,
        csr: &csr,
        database_id: 0,
        tenant_id: 1,
        collection: None,
        document_cut: Default::default(),
        edge_cut: Default::default(),
        staged_edges: None,
        strict_schema: None,
    };
    put_node_doc(
        &sparse,
        nodedb_types::Surrogate::new(1),
        obj(&[("age", Value::Integer(30))]),
    );

    let query = parse("MATCH (a)-[:KNOWS]->(b) WHERE a.age = '30' RETURN a, b").unwrap();
    let result = execute_and_finish(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    );
    assert!(matches!(result, Err(crate::Error::BadRequest { .. })));
}

#[test]
fn check_property_ops_against_real_sparse_engine() {
    let (mut csr, _store, _dir) = make_csr(&[("alice", "KNOWS", "carol")]);
    let (sparse, _sdir) = make_sparse();
    csr.set_node_surrogate("col", "alice", nodedb_types::Surrogate::new(1));
    put_node_doc(
        &sparse,
        nodedb_types::Surrogate::new(1),
        obj(&[
            ("age", Value::Integer(30)),
            ("name", Value::String("alice".into())),
        ]),
    );
    let props = props_for(&sparse, &csr);

    assert!(check(&props, "alice", "age", &ComparisonOp::Eq, "30").unwrap());
    assert!(!check(&props, "alice", "age", &ComparisonOp::Eq, "31").unwrap());
    assert!(check(&props, "alice", "age", &ComparisonOp::Neq, "31").unwrap());
    assert!(check(&props, "alice", "age", &ComparisonOp::Lt, "40").unwrap());
    assert!(!check(&props, "alice", "age", &ComparisonOp::Lt, "30").unwrap());
    assert!(check(&props, "alice", "age", &ComparisonOp::Lte, "30").unwrap());
    assert!(check(&props, "alice", "age", &ComparisonOp::Gt, "20").unwrap());
    assert!(check(&props, "alice", "age", &ComparisonOp::Gte, "30").unwrap());
    assert!(check(&props, "alice", "name", &ComparisonOp::Eq, "alice").unwrap());
    assert!(!check(&props, "alice", "missing", &ComparisonOp::Eq, "x").unwrap());
    assert!(!check(&props, "ghost", "age", &ComparisonOp::Eq, "30").unwrap());
}

#[test]
fn property_projection_returns_stored_values() {
    let (mut csr, store, _dir) = make_csr(&[("alice", "KNOWS", "bob")]);
    let (sparse, _sdir) = make_sparse();
    csr.set_node_surrogate("col", "alice", nodedb_types::Surrogate::new(1));
    let props = props_for(&sparse, &csr);
    put_node_doc(
        &sparse,
        nodedb_types::Surrogate::new(1),
        obj(&[
            ("name", Value::String("Alice".into())),
            ("age", Value::Integer(30)),
        ]),
    );

    let query = parse("MATCH (a)-[:KNOWS]->(b) IN 'col' WHERE a = 'alice' RETURN a.name, a.age, b")
        .unwrap();

    let rows = execute_and_finish(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .unwrap();

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["a.name"], s("Alice"));
    assert_eq!(rows[0]["a.age"], Value::Integer(30));
    assert_eq!(rows[0]["b"], s("bob"));
}

#[test]
fn property_projection_no_document_is_null() {
    let (mut csr, store, _dir) = make_csr(&[("alice", "KNOWS", "bob")]);
    let (sparse, _sdir) = make_sparse();
    csr.set_node_surrogate("col", "alice", nodedb_types::Surrogate::new(1));
    let props = props_for(&sparse, &csr);

    let query = parse("MATCH (a)-[:KNOWS]->(b) IN 'col' WHERE a = 'alice' RETURN a.name").unwrap();

    let rows = execute_and_finish(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .unwrap();

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["a.name"], Value::Null);
}

#[test]
fn property_projection_missing_field_is_null() {
    let (mut csr, store, _dir) = make_csr(&[("alice", "KNOWS", "bob")]);
    let (sparse, _sdir) = make_sparse();
    csr.set_node_surrogate("col", "alice", nodedb_types::Surrogate::new(1));
    let props = props_for(&sparse, &csr);
    put_node_doc(
        &sparse,
        nodedb_types::Surrogate::new(1),
        obj(&[("name", Value::String("Alice".into()))]),
    );

    let query = parse("MATCH (a)-[:KNOWS]->(b) IN 'col' WHERE a = 'alice' RETURN a.age").unwrap();

    let rows = execute_and_finish(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .unwrap();

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["a.age"], Value::Null);
}

#[test]
fn property_projection_without_collection_is_bad_request() {
    let (csr, store, _dir) = make_csr(&[("alice", "KNOWS", "bob")]);
    let (sparse, _sdir) = make_sparse();
    let props = PropertyLookup {
        sparse: &sparse,
        csr: &csr,
        database_id: 0,
        tenant_id: 1,
        collection: None,
        document_cut: Default::default(),
        edge_cut: Default::default(),
        staged_edges: None,
        strict_schema: None,
    };
    put_node_doc(
        &sparse,
        nodedb_types::Surrogate::new(1),
        obj(&[("name", Value::String("Alice".into()))]),
    );

    let query = parse("MATCH (a)-[:KNOWS]->(b) WHERE a = 'alice' RETURN a.name").unwrap();

    let result = execute_and_finish(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    );
    assert!(matches!(result, Err(crate::Error::BadRequest { .. })));
}

#[test]
fn property_projection_alias_and_identity() {
    let (mut csr, store, _dir) = make_csr(&[("alice", "KNOWS", "bob")]);
    let (sparse, _sdir) = make_sparse();
    csr.set_node_surrogate("col", "alice", nodedb_types::Surrogate::new(1));
    let props = props_for(&sparse, &csr);
    put_node_doc(
        &sparse,
        nodedb_types::Surrogate::new(1),
        obj(&[("name", Value::String("Alice".into()))]),
    );

    let query = parse("MATCH (a)-[:KNOWS]->(b) IN 'col' WHERE a = 'alice' RETURN a.name AS who, a")
        .unwrap();

    let rows = execute_and_finish(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .unwrap();

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["who"], s("Alice"));
    assert_eq!(rows[0]["a"], s("alice"));
}

#[test]
fn a_scoped_match_filters_on_the_stored_name_and_not_the_bare_one() {
    let (csr, store, _dir) = make_csr(&[("alice", "KNOWS", "bob")]);
    let (sparse, _sparse_dir) = make_sparse();
    let bare = parse("MATCH (a)-[:KNOWS]->(b) IN 'bare_name' RETURN a, b").unwrap();
    let count_with = |collection: Option<&str>| -> usize {
        let props = PropertyLookup {
            sparse: &sparse,
            csr: &csr,
            database_id: 0,
            tenant_id: 1,
            collection,
            document_cut: Default::default(),
            edge_cut: Default::default(),
            staged_edges: None,
            strict_schema: None,
        };
        crate::engine::graph::pattern::executor::core::execute(
            &bare,
            MatchExecCtx {
                csr: &csr,
                edge_store: &store,
                frontier_bitmap: None,
                is_remote_node: None,
                varlen_caps: expansion::VarLenCaps::default(),
                props: &props,
                overlay: None,
            },
        )
        .unwrap()
        .rows
        .len()
    };
    assert_eq!(count_with(Some("col")), 1);
    assert_eq!(count_with(Some("other")), 0);
    assert_eq!(count_with(None), 0);
}
