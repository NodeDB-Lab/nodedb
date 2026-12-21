use super::*;

fn tenant() -> TenantId {
    TenantId::new(1)
}

fn coll_key(coll: &str) -> (DatabaseId, TenantId, String) {
    (DatabaseId::new(1), tenant(), coll.to_string())
}

/// The neighbours merge of `node` over the durable edges `(src, label,
/// dst)`, sorted.
fn neighbors(
    overlay: &GraphTxnOverlay,
    collection: Option<&str>,
    labels: &[&str],
    node: &str,
    direction: Direction,
    durable_edges: &[(&str, &str, &str)],
) -> Vec<(String, String)> {
    let scope = StagedHopScope {
        database_id: DatabaseId::new(1),
        tenant: tenant(),
        collection,
        edge_labels: labels,
    };
    let durable_of = |pass: Direction| {
        let mut rows = Vec::new();
        for &(src, label, dst) in durable_edges {
            if matches!(pass, Direction::Out | Direction::Both) && src == node {
                rows.push((label.to_string(), dst.to_string(), String::new()));
            }
            if matches!(pass, Direction::In | Direction::Both) && dst == node {
                rows.push((label.to_string(), src.to_string(), String::new()));
            }
        }
        rows
    };
    let mut out: Vec<(String, String)> =
        merge_graph_txn_overlay_neighbors(overlay, &scope, node, direction, durable_of)
            .expect("merge")
            .into_iter()
            .map(|(l, n, _)| (l, n))
            .collect();
    out.sort();
    out
}

fn pair(l: &str, n: &str) -> (String, String) {
    (l.to_string(), n.to_string())
}

#[test]
fn staged_put_added_for_out_direction() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_put(coll_key("g"), "a", "knows", "b", Vec::new())
        .unwrap();

    let out = neighbors(&overlay, None, &[], "a", Direction::Out, &[]);
    assert_eq!(out, vec![pair("knows", "b")]);
}

#[test]
fn staged_put_added_for_in_direction() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_put(coll_key("g"), "a", "knows", "b", Vec::new())
        .unwrap();

    let out = neighbors(&overlay, None, &[], "b", Direction::In, &[]);
    assert_eq!(out, vec![pair("knows", "a")]);
}

#[test]
fn tombstoned_durable_edge_excluded() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_delete(coll_key("g"), "a", "knows", "c")
        .unwrap();

    let durable = [("a", "knows", "c")];
    let out = neighbors(&overlay, None, &[], "a", Direction::Out, &durable);
    assert!(out.is_empty());
}

/// A named collection merges only that collection's staged writes.
/// Another collection's put and tombstone leave its neighbours alone.
/// No collection spans every collection.
#[test]
fn a_named_collection_merges_only_its_own_staged_writes() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_put(coll_key("g"), "a", "knows", "c", Vec::new())
        .unwrap();
    overlay
        .stage_edge_put(coll_key("other"), "a", "knows", "d", Vec::new())
        .unwrap();
    overlay
        .stage_edge_delete(coll_key("other"), "a", "knows", "b")
        .unwrap();
    let durable = [("a", "knows", "b")];

    let scoped = neighbors(&overlay, Some("g"), &[], "a", Direction::Out, &durable);
    assert_eq!(scoped, vec![pair("knows", "b"), pair("knows", "c")]);

    let spanning = neighbors(&overlay, None, &[], "a", Direction::Out, &durable);
    assert_eq!(spanning, vec![pair("knows", "c"), pair("knows", "d")]);
}

/// `Both` reads the incoming pass by destination: deleting `a -> b`
/// removes `a` from the neighbours of `b`.
#[test]
fn both_drops_a_deleted_in_edge_queried_from_its_destination() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_delete(coll_key("g"), "a", "knows", "b")
        .unwrap();
    let durable = [("a", "knows", "b")];

    let out = neighbors(&overlay, Some("g"), &[], "b", Direction::Both, &durable);
    assert!(out.is_empty(), "{out:?}");
}

/// Deleting the reverse edge `b -> a` beside a live `a -> b` removes
/// only the reverse row.
#[test]
fn both_drops_only_the_deleted_reverse_edge() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_delete(coll_key("g"), "b", "knows", "a")
        .unwrap();
    let durable = [("a", "knows", "b"), ("b", "knows", "a")];

    let out = neighbors(&overlay, Some("g"), &[], "a", Direction::Both, &durable);
    assert_eq!(out, vec![pair("knows", "b")]);
}

/// A staged reverse put `b -> a` beside a durable `a -> b` is a second
/// physical edge, so `Both` returns a row for each.
#[test]
fn both_keeps_a_staged_reverse_put_beside_the_forward_edge() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_put(coll_key("g"), "b", "knows", "a", Vec::new())
        .unwrap();
    let durable = [("a", "knows", "b")];

    let out = neighbors(&overlay, Some("g"), &[], "a", Direction::Both, &durable);
    assert_eq!(out, vec![pair("knows", "b"), pair("knows", "b")]);
    let out = neighbors(&overlay, None, &[], "a", Direction::Both, &durable);
    assert_eq!(out, vec![pair("knows", "b"), pair("knows", "b")]);
}

/// A self-loop is one edge. `Both` lists a durable self-loop and a
/// staged self-loop once each, and a tombstoned one not at all.
#[test]
fn both_lists_a_self_loop_once() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_put(coll_key("g"), "x", "l", "x", Vec::new())
        .unwrap();
    let durable = [("a", "l", "b"), ("a", "l", "a")];
    for collection in [Some("g"), None] {
        let out = neighbors(&overlay, collection, &[], "a", Direction::Both, &durable);
        assert_eq!(out, vec![pair("l", "a"), pair("l", "b")], "{collection:?}");
        let out = neighbors(&overlay, collection, &[], "x", Direction::Both, &[]);
        assert_eq!(out, vec![pair("l", "x")], "{collection:?}");
        let out = neighbors(&overlay, collection, &["l"], "x", Direction::In, &[]);
        assert_eq!(out, vec![pair("l", "x")], "{collection:?}");
    }

    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_delete(coll_key("g"), "a", "l", "a")
        .unwrap();
    let out = neighbors(&overlay, Some("g"), &[], "a", Direction::Both, &durable);
    assert_eq!(out, vec![pair("l", "b")]);
}

#[test]
fn label_filter_excludes_non_matching_staged_edge() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_put(coll_key("g"), "a", "other_label", "b", Vec::new())
        .unwrap();

    let out = neighbors(&overlay, None, &["knows"], "a", Direction::Out, &[]);
    assert!(out.is_empty());
}

#[test]
fn label_set_keeps_staged_edges_under_any_listed_label() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_put(coll_key("g"), "a", "knows", "b", Vec::new())
        .unwrap();
    overlay
        .stage_edge_put(coll_key("g"), "a", "works", "c", Vec::new())
        .unwrap();
    overlay
        .stage_edge_put(coll_key("g"), "a", "likes", "d", Vec::new())
        .unwrap();

    let out = neighbors(
        &overlay,
        None,
        &["knows", "works", "absent"],
        "a",
        Direction::Out,
        &[],
    );
    assert_eq!(
        out,
        vec![
            ("knows".to_string(), "b".to_string()),
            ("works".to_string(), "c".to_string()),
        ]
    );
}

#[test]
fn build_delta_carries_staged_edges_and_tombstones() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_put(coll_key("g"), "a", "knows", "b", Vec::new())
        .unwrap();
    overlay
        .stage_edge_delete(coll_key("g"), "x", "knows", "y")
        .unwrap();

    let delta = build_graph_overlay_delta(&overlay, DatabaseId::new(1), tenant()).expect("delta");
    assert!(!delta.is_empty());
    let out: Vec<_> = delta.out_neighbors("a", &[]).collect();
    assert_eq!(out, vec![("knows", "b")]);
    let inn: Vec<_> = delta.in_neighbors("b", &[]).collect();
    assert_eq!(inn, vec![("knows", "a")]);
    assert!(delta.is_tombstoned("x", "knows", "y"));
}

#[test]
fn build_delta_scopes_to_database_tenant() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_put(coll_key("g"), "a", "knows", "b", Vec::new())
        .unwrap();

    // A different database id sees none of the staged edges.
    let delta = build_graph_overlay_delta(&overlay, DatabaseId::new(999), tenant()).expect("delta");
    assert!(delta.is_empty());
}

#[test]
fn unrelated_node_unaffected() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_put(coll_key("g"), "a", "knows", "b", Vec::new())
        .unwrap();

    let out = neighbors(&overlay, None, &[], "z", Direction::Out, &[]);
    assert!(out.is_empty());
}

fn quad(src: &str, dst: &str) -> (String, String, String, String) {
    (
        src.to_string(),
        "knows".to_string(),
        dst.to_string(),
        String::new(),
    )
}

/// The collection merge folds only the named collection's staged writes:
/// a tombstone there removes a durable edge, a put there adds one, and
/// another collection's put is not an edge of this collection.
#[test]
fn collection_merge_folds_only_its_own_collection() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_delete(coll_key("g"), "a", "knows", "b")
        .unwrap();
    overlay
        .stage_edge_put(coll_key("g"), "c", "knows", "a", Vec::new())
        .unwrap();
    overlay
        .stage_edge_put(coll_key("other"), "a", "knows", "d", Vec::new())
        .unwrap();

    let out = merge_graph_txn_overlay_collection_edges(
        Some(&overlay),
        &coll_key("g"),
        "a",
        &[],
        Direction::Both,
        vec![quad("a", "b"), quad("a", "e")],
    )
    .expect("merge");
    assert_eq!(out, vec![quad("a", "e"), quad("c", "a")]);
}

fn hop_scope<'a>(collection: Option<&'a str>, labels: &'a [&'a str]) -> StagedHopScope<'a> {
    StagedHopScope {
        database_id: DatabaseId::new(1),
        tenant: tenant(),
        collection,
        edge_labels: labels,
    }
}

fn durable_hop(label: &str, node: &str) -> (String, String, String, f64) {
    (label.to_string(), node.to_string(), String::new(), 1.0)
}

/// In one collection: a tombstone drops a durable edge, a re-put carries
/// its staged map, a new put joins with its map, and another
/// collection's put stays out.
#[test]
fn staged_hop_pass_folds_its_collection() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_delete(coll_key("g"), "a", "knows", "b")
        .unwrap();
    overlay
        .stage_edge_put(coll_key("g"), "a", "knows", "c", vec![0x80])
        .unwrap();
    overlay
        .stage_edge_put(coll_key("g"), "a", "knows", "d", vec![0x81])
        .unwrap();
    overlay
        .stage_edge_put(coll_key("g"), "a", "likes", "e", Vec::new())
        .unwrap();
    overlay
        .stage_edge_put(coll_key("other"), "a", "knows", "f", Vec::new())
        .unwrap();

    let mut out = merge_staged_hop_pass(
        &overlay,
        &hop_scope(Some("g"), &["knows"]),
        "a",
        Orientation::Out,
        vec![
            durable_hop("knows", "b"),
            durable_hop("knows", "c"),
            durable_hop("knows", "z"),
        ],
    )
    .expect("merge");
    out.sort_by(|a, b| (&a.0, &a.1, &a.2).cmp(&(&b.0, &b.1, &b.2)));
    assert_eq!(
        out,
        vec![
            (
                "knows".to_string(),
                "c".to_string(),
                String::new(),
                1.0,
                Some(vec![0x80u8])
            ),
            (
                "knows".to_string(),
                "d".to_string(),
                String::new(),
                1.0,
                Some(vec![0x81u8])
            ),
            (
                "knows".to_string(),
                "z".to_string(),
                String::new(),
                1.0,
                None
            ),
        ]
    );
}

/// An incoming pass resolves each row to its physical `(src, dst)`.
#[test]
fn staged_hop_pass_reads_incoming_edges_by_destination() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_delete(coll_key("g"), "x", "knows", "a")
        .unwrap();
    overlay
        .stage_edge_put(coll_key("g"), "y", "knows", "a", vec![0x80])
        .unwrap();
    overlay
        .stage_edge_put(coll_key("g"), "a", "knows", "w", Vec::new())
        .unwrap();

    let mut out = merge_staged_hop_pass(
        &overlay,
        &hop_scope(Some("g"), &[]),
        "a",
        Orientation::In,
        vec![durable_hop("knows", "x"), durable_hop("knows", "v")],
    )
    .expect("merge");
    out.sort_by(|a, b| (&a.0, &a.1, &a.2).cmp(&(&b.0, &b.1, &b.2)));
    assert_eq!(
        out,
        vec![
            (
                "knows".to_string(),
                "v".to_string(),
                String::new(),
                1.0,
                None
            ),
            (
                "knows".to_string(),
                "y".to_string(),
                String::new(),
                1.0,
                Some(vec![0x80u8])
            ),
        ]
    );
}

/// A label-only hop folds every collection's writes and carries no map.
#[test]
fn staged_hop_pass_without_collection_spans_collections() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_delete(coll_key("g"), "a", "knows", "b")
        .unwrap();
    overlay
        .stage_edge_put(coll_key("other"), "a", "knows", "f", vec![0x80])
        .unwrap();

    let mut out = merge_staged_hop_pass(
        &overlay,
        &hop_scope(None, &[]),
        "a",
        Orientation::Out,
        vec![durable_hop("knows", "b")],
    )
    .expect("merge");
    out.sort_by(|a, b| (&a.0, &a.1, &a.2).cmp(&(&b.0, &b.1, &b.2)));
    assert_eq!(
        out,
        vec![(
            "knows".to_string(),
            "f".to_string(),
            String::new(),
            1.0,
            None
        )]
    );
}

#[test]
fn collection_merge_without_overlay_sorts_and_dedups() {
    let out = merge_graph_txn_overlay_collection_edges(
        None,
        &coll_key("g"),
        "a",
        &[],
        Direction::Both,
        vec![quad("a", "z"), quad("a", "b"), quad("a", "z")],
    )
    .expect("merge");
    assert_eq!(out, vec![quad("a", "b"), quad("a", "z")]);
}

#[test]
fn staged_hop_pass_preserves_distinct_parallel_edge_ids() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_delete_with_id(coll_key("g"), "a", "knows", "b", "e1")
        .unwrap();
    overlay
        .stage_edge_put_with_id(coll_key("g"), "a", "knows", "b", "e3", vec![0x82])
        .unwrap();

    let mut out = merge_staged_hop_pass(
        &overlay,
        &hop_scope(Some("g"), &["knows"]),
        "a",
        Orientation::Out,
        vec![
            ("knows".to_string(), "b".to_string(), "e1".to_string(), 1.0),
            ("knows".to_string(), "b".to_string(), "e2".to_string(), 2.5),
        ],
    )
    .expect("merge");
    out.sort_by(|a, b| a.2.cmp(&b.2));
    assert_eq!(
        out,
        vec![
            (
                "knows".to_string(),
                "b".to_string(),
                "e2".to_string(),
                2.5,
                None
            ),
            (
                "knows".to_string(),
                "b".to_string(),
                "e3".to_string(),
                1.0,
                Some(vec![0x82u8])
            ),
        ]
    );
}
