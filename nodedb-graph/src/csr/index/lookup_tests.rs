// SPDX-License-Identifier: Apache-2.0

//! Live adjacency iteration tests across dense and buffered edges.

use super::types::CsrIndex;
use crate::test_support::test_memory;

fn names(csr: &CsrIndex, node: &str) -> Vec<(String, String)> {
    csr.iter_out_edges(csr.node_id(node).unwrap())
        .map(|(label, target)| (csr.label_name(label).into(), csr.node_name(target).into()))
        .collect()
}

#[test]
fn live_iterators_preserve_dense_then_buffer_order() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("a", "FIRST", "b").unwrap();
    assert_eq!(names(&csr, "a"), vec![("FIRST".into(), "b".into())]);
    csr.compact().unwrap();
    assert_eq!(names(&csr, "a"), vec![("FIRST".into(), "b".into())]);
    csr.add_edge("a", "SECOND", "c").unwrap();
    assert_eq!(
        names(&csr, "a"),
        vec![("FIRST".into(), "b".into()), ("SECOND".into(), "c".into())]
    );
    let a = csr.node_id_raw("a").unwrap();
    assert_eq!(csr.iter_out_edges_raw(a).count(), 2);
    for target in ["b", "c"] {
        let tagged = csr.node_id(target).unwrap();
        let inbound: Vec<_> = csr
            .iter_in_edges(tagged)
            .map(|(_, source)| csr.node_name(source))
            .collect();
        assert_eq!(inbound, vec!["a"]);
        assert_eq!(
            csr.iter_in_edges_raw(csr.node_id_raw(target).unwrap())
                .count(),
            1
        );
    }
    assert_eq!(csr.iter_out_edges_raw(u32::MAX).count(), 0);
    assert_eq!(csr.iter_in_edges_raw(u32::MAX).count(), 0);
}

#[test]
fn collection_tombstones_remove_only_the_matching_copy() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge_in_collection("a", "LINK", "b", "first")
        .unwrap();
    csr.add_edge_in_collection("a", "LINK", "b", "second")
        .unwrap();
    csr.compact().unwrap();
    csr.remove_edge_in_collection("a", "LINK", "b", "first");
    csr.add_edge("a", "STAGED", "c").unwrap();
    csr.remove_edge("a", "STAGED", "c");
    assert_eq!(names(&csr, "a"), vec![("LINK".into(), "b".into())]);
    assert_eq!(csr.iter_in_edges(csr.node_id("b").unwrap()).count(), 1);
    assert_eq!(csr.iter_in_edges(csr.node_id("c").unwrap()).count(), 0);
}
