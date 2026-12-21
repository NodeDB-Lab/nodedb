use nodedb_types::SystemTimeScope;

use super::*;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};

/// A by-name side reads the current rows. A side at a block's snapshot
/// never falls back to a current read: the coordinator resolves it to an
/// input, so a by-name one is refused.
#[test]
fn a_by_name_side_at_a_snapshot_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let task = make_default_task();
    let current = SystemTimeScope::Current;
    let rows = core.join_side_rows(
        &task,
        1,
        JoinSideSource {
            collection: "absent",
            input: None,
            rls_filters: &[],
            system_time: &current,
        },
        16,
    );
    assert!(rows.is_ok(), "a current by-name side scans");

    let snapshot = SystemTimeScope::TxnSnapshot {
        ordinal: 42,
        cut_marker: 0,
    };
    let refused = core.join_side_rows(
        &task,
        1,
        JoinSideSource {
            collection: "absent",
            input: None,
            rls_filters: &[],
            system_time: &snapshot,
        },
        16,
    );
    let Err(response) = refused else {
        panic!("a by-name side at a snapshot must be refused");
    };
    assert_eq!(response.status, Status::Error);
}
