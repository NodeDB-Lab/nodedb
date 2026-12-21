use super::*;
use nodedb_types::OrdinalClock;

const T: TenantId = TenantId::new(1);
const COLL: &str = "people";

/// A self-loop is one edge. `Both` lists it once, beside the node's
/// other edges.
#[test]
fn both_lists_a_self_loop_once() {
    let dir = tempfile::tempdir().unwrap();
    let store = EdgeStore::open(&dir.path().join("graph.redb")).unwrap();
    let clock = OrdinalClock::new();
    for (src, dst) in [("a", "b"), ("a", "a")] {
        let ord = clock.next_ordinal();
        store
            .put_edge_versioned(
                EdgeRef::new(DatabaseId::DEFAULT, T, COLL, src, "L", dst),
                b"",
                ord,
                ord,
                i64::MAX,
            )
            .unwrap();
    }
    let db = DatabaseId::DEFAULT.as_u64();
    let mut both: Vec<(String, String)> = store
        .neighbors(db, T, COLL, "a", None, Direction::Both)
        .unwrap()
        .into_iter()
        .map(|edge| (edge.src_id, edge.dst_id))
        .collect();
    both.sort();
    let pair = |s: &str, d: &str| (s.to_string(), d.to_string());
    assert_eq!(both, vec![pair("a", "a"), pair("a", "b")]);
    let inbound = store
        .neighbors(db, T, COLL, "a", None, Direction::In)
        .unwrap();
    assert_eq!(inbound.len(), 1);
}
