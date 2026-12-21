use nodedb_graph::{Direction, SurrogateBfsParams};
use nodedb_types::{DatabaseId, Surrogate, TenantId};

use super::*;
use crate::engine::graph::edge_store::EdgeRef;

const DB: DatabaseId = DatabaseId::DEFAULT;

fn tenant() -> TenantId {
    TenantId::new(1)
}

fn store_with_a_bound_edge(path: &std::path::Path) -> EdgeStore {
    let store = EdgeStore::open(path).unwrap();
    store
        .put_edge_versioned(
            EdgeRef::new(DB, tenant(), "people", "a", "knows", "b")
                .with_surrogates(Surrogate::new(10), Surrogate::new(20)),
            b"{}",
            100,
            100,
            i64::MAX,
        )
        .unwrap();
    store
}

/// The whole point of the durable binding: reopen the store, rebuild, and a
/// surrogate-domain read still finds the graph.
///
/// Before the identity table existed, the rebuild produced a structurally
/// correct CSR with no surrogate bound to any node — so a cross-engine
/// traversal reached everything and could report none of it, which reads as
/// "the graph is empty" rather than "identity was lost on restart".
#[test]
fn a_reopened_store_rebuilds_with_node_identities_intact() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("graph.redb");
    drop(store_with_a_bound_edge(&path));

    // Reopen: this is what `CoreLoop::open` does on every start.
    let reopened = EdgeStore::open(&path).unwrap();
    let csr = rebuild_from_store(&reopened).unwrap();

    assert_eq!(csr.node_surrogate("people", "a"), Some(Surrogate::new(10)));
    assert_eq!(csr.node_surrogate("people", "b"), Some(Surrogate::new(20)));

    let seeds = [csr
        .local_id_for_surrogate("people", Surrogate::new(10))
        .expect(
            "a surrogate-seeded read must resolve after a restart, not just after a live write",
        )];
    let hops = csr.traverse_surrogates_in_collection(SurrogateBfsParams {
        seeds: &seeds,
        label_filter: &[],
        direction: Direction::Out,
        max_depth: 2,
        max_visited: 100,
        collection: "people",
    });
    assert!(
        hops.reached.contains(Surrogate::new(20)),
        "the neighbour must be intersectable with another engine's bitmap"
    );
    assert_eq!(hops.unaddressable, 0);
}

/// A store written before the identity table existed rebuilds normally —
/// with no bindings, which is exactly the state it was in.
#[test]
fn a_rebuild_without_any_bindings_still_produces_the_graph() {
    let dir = tempfile::tempdir().unwrap();
    let store = EdgeStore::open(&dir.path().join("graph.redb")).unwrap();
    store
        .put_edge_versioned(
            EdgeRef::new(DB, tenant(), "people", "a", "knows", "b"),
            b"{}",
            100,
            100,
            i64::MAX,
        )
        .unwrap();

    let csr = rebuild_from_store(&store).unwrap();
    assert!(csr.contains_node("a") && csr.contains_node("b"));
    assert_eq!(csr.node_surrogate("people", "a"), None);
}

/// A restart keeps every property's type: the reopened store returns the
/// exact typed object, and the rebuilt CSR weighs the edge by its Decimal
/// `weight`.
#[test]
fn a_reopened_store_rebuilds_with_typed_properties_intact() {
    use nodedb_types::Value;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("graph.redb");
    let fields = std::collections::HashMap::from([
        (
            "weight".to_string(),
            Value::Decimal("12.50".parse().unwrap()),
        ),
        (
            "id".to_string(),
            Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
        ),
        (
            "at".to_string(),
            Value::DateTime(nodedb_types::NdbDateTime::from_micros(
                1_700_000_000_000_000,
            )),
        ),
        ("blob".to_string(), Value::Bytes(vec![0, 1, 255])),
    ]);
    let image = nodedb_graph::encode_edge_properties(fields.clone()).unwrap();
    let store = EdgeStore::open(&path).unwrap();
    store
        .put_edge_versioned(
            EdgeRef::new(DB, tenant(), "people", "a", "knows", "b"),
            &image,
            100,
            100,
            i64::MAX,
        )
        .unwrap();
    drop(store);

    let reopened = EdgeStore::open(&path).unwrap();
    let stored = reopened
        .get_edge(DB.as_u64(), tenant(), "people", "a", "knows", "b")
        .unwrap()
        .expect("the edge survives the restart");
    assert_eq!(
        nodedb_graph::decode_edge_properties(&stored).unwrap(),
        fields
    );
    let csr = rebuild_from_store(&reopened).unwrap();
    assert_eq!(
        csr.edge_weight_in_collection("a", "knows", "b", "people"),
        Some(12.5)
    );
}

#[test]
fn shared_node_names_stay_isolated_across_reopen_and_purge() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("graph.redb");
    {
        let store = EdgeStore::open(&path).unwrap();
        store
            .put_edge_versioned(
                EdgeRef::new(DB, tenant(), "x1", "a", "knows", "c")
                    .with_surrogates(Surrogate::new(10), Surrogate::new(20)),
                b"{}",
                100,
                100,
                i64::MAX,
            )
            .unwrap();
        store
            .put_edge_versioned(
                EdgeRef::new(DB, tenant(), "x2", "a", "knows", "c")
                    .with_surrogates(Surrogate::new(110), Surrogate::new(120)),
                b"{}",
                200,
                200,
                i64::MAX,
            )
            .unwrap();
    }

    let reopened = EdgeStore::open(&path).unwrap();
    let csr = rebuild_from_store(&reopened).unwrap();
    assert_eq!(csr.node_surrogate("x1", "a"), Some(Surrogate::new(10)));
    assert_eq!(csr.node_surrogate("x1", "c"), Some(Surrogate::new(20)));
    assert_eq!(csr.node_surrogate("x2", "a"), Some(Surrogate::new(110)));
    assert_eq!(csr.node_surrogate("x2", "c"), Some(Surrogate::new(120)));
    assert_eq!(
        csr.node_id_for_surrogate("x1", Surrogate::new(10)),
        Some("a")
    );
    assert_eq!(csr.node_id_for_surrogate("x2", Surrogate::new(10)), None);
    assert_eq!(
        csr.node_id_for_surrogate("x2", Surrogate::new(110)),
        Some("a")
    );
    assert_eq!(csr.node_id_for_surrogate("x1", Surrogate::new(110)), None);

    reopened
        .purge_collection(DB.as_u64(), tenant(), "x2")
        .unwrap();
    let after_purge = rebuild_from_store(&reopened).unwrap();
    assert_eq!(
        after_purge.node_surrogate("x1", "a"),
        Some(Surrogate::new(10))
    );
    assert_eq!(
        after_purge.node_surrogate("x1", "c"),
        Some(Surrogate::new(20))
    );
    assert_eq!(after_purge.node_surrogate("x2", "a"), None);
    assert_eq!(after_purge.node_surrogate("x2", "c"), None);
    assert_eq!(
        after_purge.node_id_for_surrogate("x2", Surrogate::new(110)),
        None
    );
    assert_eq!(
        reopened.node_surrogate(DB, tenant(), "x1", "a").unwrap(),
        Some(10)
    );
    assert_eq!(
        reopened.node_surrogate(DB, tenant(), "x2", "a").unwrap(),
        None
    );
}
