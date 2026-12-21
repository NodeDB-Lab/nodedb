use crate::bridge::envelope::{ErrorCode, Status};
use crate::data::executor::core_loop::tests::make_core_with_dir;
use nodedb_types::sync::wire::SyncProvenance;

use super::super::local::tests::{
    dead_letters, install_unique_email, task_at, user_delta, users_params,
};

fn provenance(seq: u64) -> SyncProvenance {
    SyncProvenance {
        producer_id: 9,
        epoch: 2,
        stream_id: 1,
        seq,
    }
}

/// A peer delta a constraint refuses is an error, so its record is
/// cancelled. The stream's mark still advances, the row stays absent, and
/// the dead-letter entry names the producing peer.
#[test]
fn a_terminal_refusal_is_an_error_that_advances_the_mark() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
    let seed = task_at(10);
    install_unique_email(&mut core, &seed);
    let first = user_delta(2, "a", "x@y.com");
    assert_eq!(
        core.execute_crdt_apply(&seed, users_params("a", &first))
            .status,
        Status::Ok
    );

    let second = user_delta(3, "b", "x@y.com");
    let prov = provenance(1);
    let mut params = users_params("b", &second);
    params.peer_id = 3;
    params.provenance = Some(&prov);
    let response = core.execute_crdt_apply(&task_at(11), params);

    assert_eq!(response.status, Status::Error);
    assert!(
        matches!(
            response.error_code.as_deref(),
            Some(ErrorCode::SyncRejected { applied_seq: 1, provenance, .. })
                if *provenance == prov
        ),
        "got {:?}",
        response.error_code
    );
    assert_eq!(core.sync_hwm_value(9, 1), 1, "the mark advanced");
    let task = task_at(11);
    assert!(
        core.crdt_engines
            .get(&(task.request.database_id, task.request.tenant_id))
            .is_some_and(|engine| !engine.row_exists("users", "b"))
    );
    let entries = dead_letters(&mut core);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].peer_id, 3);
    assert_eq!(entries[0].source_lsn, Some(11));
}

/// A peer delta a constraint refuses while the dead-letter queue is full
/// is an error that holds the mark: nothing records it, so the sender
/// keeps it and its re-push at the same seq is admitted.
#[test]
fn a_refusal_the_full_dead_letter_queue_refuses_holds_the_mark() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
    let seed = task_at(10);
    install_unique_email(&mut core, &seed);
    let first = user_delta(2, "a", "x@y.com");
    assert_eq!(
        core.execute_crdt_apply(&seed, users_params("a", &first))
            .status,
        Status::Ok
    );
    let capacity = core
        .get_crdt_engine(seed.request.database_id, seed.request.tenant_id)
        .expect("engine")
        .fill_dead_letter_queue_for_test();

    let second = user_delta(3, "b", "x@y.com");
    let prov = provenance(1);
    let mut params = users_params("b", &second);
    params.peer_id = 3;
    params.provenance = Some(&prov);
    let response = core.execute_crdt_apply(&task_at(11), params);

    assert_eq!(response.status, Status::Error);
    assert!(
        matches!(
            response.error_code.as_deref(),
            Some(ErrorCode::SyncNotApplied {
                hold: crate::bridge::envelope::SyncHold::Gap { expected: 1 },
                applied_seq: 0,
            })
        ),
        "got {:?}",
        response.error_code
    );
    assert_eq!(core.sync_hwm_value(9, 1), 0, "the mark is held");
    assert!(
        core.crdt_engines
            .get(&(seed.request.database_id, seed.request.tenant_id))
            .is_some_and(|engine| !engine.row_exists("users", "b"))
    );
    assert_eq!(dead_letters(&mut core).len(), capacity, "nothing queued");
}

/// A peer delta a constraint refuses while the store refuses its
/// dead-letter entry is an error that holds the mark, and the queue keeps
/// no entry storage lacks.
#[test]
fn a_refusal_whose_dead_letter_the_store_refuses_holds_the_mark() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
    let seed = task_at(10);
    install_unique_email(&mut core, &seed);
    let first = user_delta(2, "a", "x@y.com");
    assert_eq!(
        core.execute_crdt_apply(&seed, users_params("a", &first))
            .status,
        Status::Ok
    );
    core.sparse.break_crdt_dead_letter_table_for_test();

    let second = user_delta(3, "b", "x@y.com");
    let prov = provenance(1);
    let mut params = users_params("b", &second);
    params.peer_id = 3;
    params.provenance = Some(&prov);
    let response = core.execute_crdt_apply(&task_at(11), params);

    assert_eq!(response.status, Status::Error);
    assert!(
        matches!(
            response.error_code.as_deref(),
            Some(ErrorCode::SyncNotApplied {
                hold: crate::bridge::envelope::SyncHold::Gap { expected: 1 },
                applied_seq: 0,
            })
        ),
        "got {:?}",
        response.error_code
    );
    assert_eq!(core.sync_hwm_value(9, 1), 0, "the mark is held");
    assert!(
        core.crdt_engines
            .get(&(seed.request.database_id, seed.request.tenant_id))
            .is_some_and(|engine| !engine.row_exists("users", "b"))
    );
    assert!(dead_letters(&mut core).is_empty(), "nothing queued");
}

/// A delta with no target document is refused before anything installs.
#[test]
fn a_delta_without_a_target_document_is_refused_before_it_installs() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
    let delta = user_delta(3, "b", "x@y.com");
    let prov = provenance(1);
    let mut params = users_params("", &delta);
    params.provenance = Some(&prov);

    let response = core.execute_crdt_apply(&task_at(11), params);

    assert!(matches!(
        response.error_code.as_deref(),
        Some(ErrorCode::SyncRejected { .. })
    ));
    let task = task_at(11);
    assert!(
        !core
            .crdt_engines
            .get(&(task.request.database_id, task.request.tenant_id))
            .is_some_and(|engine| engine.row_exists("users", "b")),
        "nothing installed"
    );
}

/// A peer delta admitted against a constraint version this replica has
/// not installed is fenced: nothing imports and the mark is held. Once
/// the version installs, the re-push at the same seq applies.
#[test]
fn a_delta_ahead_of_the_installed_constraint_version_is_fenced() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
    let seed = task_at(10);
    install_unique_email(&mut core, &seed);
    let delta = user_delta(3, "b", "b@y.com");
    let prov = provenance(1);
    let fenced_params = || {
        let mut params = users_params("b", &delta);
        params.peer_id = 3;
        params.provenance = Some(&prov);
        params.constraint_version_required = 2;
        params
    };
    let row_present = |core: &crate::data::executor::core_loop::CoreLoop| {
        core.crdt_engines
            .get(&(seed.request.database_id, seed.request.tenant_id))
            .is_some_and(|engine| engine.row_exists("users", "b"))
    };

    core.execute_crdt_apply(&task_at(11), fenced_params());
    assert_eq!(core.sync_hwm_value(9, 1), 0, "the mark is held");
    assert!(!row_present(&core), "a fenced delta imports nothing");

    let engine = core
        .get_crdt_engine(seed.request.database_id, seed.request.tenant_id)
        .expect("engine");
    assert!(
        engine
            .set_collection_constraints(
                "users",
                2,
                vec![nodedb_crdt::Constraint {
                    name: "users_email_unique".into(),
                    collection: "users".into(),
                    field: "email".into(),
                    kind: nodedb_crdt::ConstraintKind::Unique,
                }],
            )
            .expect("constraint install")
    );
    let response = core.execute_crdt_apply(&task_at(12), fenced_params());
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    assert_eq!(
        core.sync_hwm_value(9, 1),
        1,
        "the re-push advanced the mark"
    );
    assert!(row_present(&core), "the re-push imported the row");
}
