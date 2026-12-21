use super::*;
use nodedb_physical::physical_plan::{GraphReadScope, GraphSystemCut};

#[test]
fn doc_cut_preserves_txn_snapshot_for_temporal_and_scope() {
    let temporal = TemporalScope {
        system_time: SystemTimeScope::TxnSnapshot {
            ordinal: 42,
            cut_marker: 7,
        },
        valid_time: ValidTime::At(1_000),
    };
    let cut = DocCut::of_temporal(&temporal);
    assert_eq!(
        cut.txn_snapshot(),
        Some(TxnSnapshotCut {
            ordinal: 42,
            cut_marker: 7,
        })
    );
    assert_eq!(cut.clauses("bi").unwrap(), " AS OF VALID TIME 1000");

    let scope = GraphReadScope {
        system: GraphSystemCut::TxnSnapshot(99),
        valid_at_ms: None,
        cut_marker: 3,
    };
    let scoped = DocCut::of_scope(&scope);
    assert_eq!(
        scoped.txn_snapshot(),
        Some(TxnSnapshotCut {
            ordinal: 99,
            cut_marker: 3,
        })
    );
    assert_eq!(scoped.clauses("bi").unwrap(), "");
}
