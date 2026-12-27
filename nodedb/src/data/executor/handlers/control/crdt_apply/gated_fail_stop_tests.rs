// SPDX-License-Identifier: BUSL-1.1

use nodedb_types::fail_point::FailGuard;
use nodedb_types::sync::wire::SyncProvenance;

use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::make_core_with_dir;

use super::super::local::tests::{task_at, user_delta, users_params};

/// A kept sync apply whose write note fails stops the core: the CRDT state
/// holds the delta, and no later task may read past the missing note.
#[test]
fn a_kept_sync_apply_whose_write_note_fails_stops_the_core() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
    let prov = SyncProvenance {
        producer_id: 9,
        epoch: 2,
        stream_id: 1,
        seq: 1,
    };
    let delta = user_delta(2, "a", "x@y.com");
    let mut params = users_params("a", &delta);
    params.provenance = Some(&prov);

    let _fail = FailGuard::fail("write_note::collection", "note refused");
    let response = core.execute_crdt_apply(&task_at(10), params);

    assert_eq!(response.status, Status::Error);
    assert!(
        core.fail_stop.is_stopped(),
        "a delta the CRDT state kept without its write note stops the core"
    );
}

/// The apply without provenance keeps its delta the same way.
#[test]
fn a_kept_local_apply_whose_write_note_fails_stops_the_core() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
    let delta = user_delta(2, "a", "x@y.com");
    let mut params = users_params("a", &delta);
    params.provenance = None;

    let _fail = FailGuard::fail("write_note::collection", "note refused");
    let response = core.execute_crdt_apply(&task_at(10), params);

    assert_eq!(response.status, Status::Error);
    assert!(core.fail_stop.is_stopped());
}
