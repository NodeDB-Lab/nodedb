use super::*;

#[test]
fn a_cut_reads_its_ordinal_and_a_snapshot_merges_the_overlay() {
    assert_eq!(
        SearchCut::of(SystemTimeScope::Current).unwrap(),
        SearchCut {
            at: None,
            merge_overlay: true
        }
    );
    assert_eq!(
        SearchCut::of(SystemTimeScope::Pinned {
            ordinal: 9,
            cut_marker: 0
        })
        .unwrap(),
        SearchCut {
            at: Some(9),
            merge_overlay: false
        }
    );
    assert_eq!(
        SearchCut::of(SystemTimeScope::TxnSnapshot {
            ordinal: 9,
            cut_marker: 0
        })
        .unwrap(),
        SearchCut {
            at: Some(9),
            merge_overlay: true
        }
    );
    assert!(SearchCut::of(SystemTimeScope::AllVersions).is_err());
}

#[test]
fn payload_atoms_become_row_filters() {
    let filters = payload_atoms_as_filters(&[
        PayloadAtom::Eq("owner".into(), Value::String("a".into())),
        PayloadAtom::Range {
            field: "score".into(),
            low: Some(Value::Integer(1)),
            low_inclusive: true,
            high: Some(Value::Integer(5)),
            high_inclusive: false,
        },
    ])
    .expect("known atoms");
    let ops: Vec<FilterOp> = filters.iter().map(|f| f.op).collect();
    assert_eq!(ops, vec![FilterOp::Eq, FilterOp::Gte, FilterOp::Lt]);
}
