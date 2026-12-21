use nodedb_vector::collection::EndedNodeExport;

use super::*;

/// Each row keeps its live vector with its start and every ended node
/// in `sys_from` order. A row the backup holds deleted keeps its ended
/// nodes.
#[test]
fn nodes_group_by_row_with_their_spans() {
    let s = Surrogate::new(3);
    let gone = Surrogate::new(4);
    let history = VectorIndexHistory {
        live_starts: vec![(0, 20)],
        ended: vec![
            EndedNodeExport {
                vector: vec![1.0, 0.0],
                surrogate: s,
                sys_from: 10,
                sys_to: 20,
            },
            EndedNodeExport {
                vector: vec![0.5, 0.5],
                surrogate: gone,
                sys_from: 5,
                sys_to: 8,
            },
        ],
    };
    let IndexRows { rows, dim } =
        index_rows(vec![(0, vec![0.0, 1.0], Some(s))], history).expect("group");
    assert_eq!(dim, 2);
    assert_eq!(rows[&s].live_from, 20);
    assert_eq!(rows[&s].ended.len(), 1);
    assert!(rows[&gone].live.is_empty());
    assert_eq!(rows[&gone].ended[0].sys_from, 5);
}

/// A node with no surrogate is a corrupt capture.
#[test]
fn an_unbound_node_fails_the_group() {
    assert!(index_rows(vec![(0, vec![1.0], None)], VectorIndexHistory::default()).is_err());
}

/// A row with a carried key binds it. A row with none, ended nodes only
/// included, is kept for a fresh surrogate: an AS OF read finds it.
#[test]
fn a_row_binds_its_carried_key_or_takes_a_fresh_surrogate() {
    let ended_only = RowNodes {
        ended: vec![VectorRestoreNode {
            vector: vec![1.0],
            sys_from: 5,
            sys_to: 8,
        }],
        ..RowNodes::empty()
    };
    let rows = BTreeMap::from([
        (Surrogate::new(3), RowNodes::empty()),
        (Surrogate::new(4), ended_only),
    ]);
    let pks: HashMap<u32, &[u8]> = [(3, b"doc-3".as_slice())].into_iter().collect();
    let keyed = row_keys(rows, &pks);
    assert_eq!(keyed.len(), 2);
    assert_eq!(keyed[0].0, RowKey::Carried(b"doc-3".to_vec()));
    assert_eq!(keyed[1].0, RowKey::Keyless);
    assert_eq!((keyed[1].1).0, Surrogate::new(4));
}
