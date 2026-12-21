use super::*;

#[test]
fn grouping_ignores_the_occurrence() {
    let first = ArraySnapshotBufferPoisoned {
        array: "a",
        tenant_id: 1,
        database_id: 0,
        discarded: 2,
    };
    let second = ArraySnapshotBufferPoisoned {
        array: "b",
        tenant_id: 9,
        database_id: 4,
        discarded: 7,
    };
    assert_eq!(first.grouping_key(), second.grouping_key());
}
