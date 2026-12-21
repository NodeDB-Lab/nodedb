use super::*;

fn partial(lsn: u64, ops_through: u64) -> PartialRecords {
    PartialRecords::naming(PartialRecord { lsn, ops_through })
}

#[test]
fn a_partial_stamp_skips_exactly_the_flushed_ops() {
    let stamp = partial(20, 3).union(&partial(9, 1));
    assert!(stamp.skips(20, 0) && stamp.skips(20, 2));
    assert!(!stamp.skips(20, 3), "op 3 is the first op not flushed");
    assert!(stamp.skips(9, 0) && !stamp.skips(9, 1));
    assert!(
        !stamp.skips(10, 0),
        "a record the set does not name replays"
    );
    assert!(stamp.validate().is_ok());
}

#[test]
fn a_union_keeps_the_largest_flushed_prefix_of_each_record() {
    let union = partial(20, 3).union(&partial(20, 7)).union(&partial(30, 2));
    assert_eq!(
        union.records(),
        [
            PartialRecord {
                lsn: 20,
                ops_through: 7
            },
            PartialRecord {
                lsn: 30,
                ops_through: 2
            }
        ]
    );
    assert_eq!(union, partial(30, 2).union(&partial(20, 7)));
}

#[test]
fn a_record_named_whole_leaves_the_set() {
    let set = partial(5, 2).union(&partial(20, 3)).union(&partial(40, 1));
    let whole = ReplayStamp::through(10).union(&ReplayStamp::naming(40));
    assert_eq!(set.pruned(&whole), partial(20, 3));
}

#[test]
fn a_record_with_no_op_names_nothing() {
    assert!(partial(20, 0).is_empty());
    assert!(!partial(20, 0).skips(20, 0));
}

#[test]
fn a_malformed_set_does_not_validate() {
    let empty = PartialRecords {
        records: vec![PartialRecord {
            lsn: 4,
            ops_through: 0,
        }],
    };
    assert_eq!(
        empty.validate(),
        Err(InvalidPartialRecords::Empty { lsn: 4 })
    );
    let unordered = PartialRecords {
        records: vec![
            PartialRecord {
                lsn: 9,
                ops_through: 1,
            },
            PartialRecord {
                lsn: 9,
                ops_through: 2,
            },
        ],
    };
    assert!(unordered.validate().is_err());
}
