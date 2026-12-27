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

/// A strict CRDT collection keeps NOT NULL on its primary key, so a synced
/// delta omitting that key is rejected with a dead letter and advances the
/// high-water mark rather than rolling back and holding a repeated Gap.
#[test]
fn a_strict_collection_delta_without_primary_key_dead_letters_instead_of_holding_gap() {
    use crate::control::security::catalog::{StoredCollection, collection_constraints};
    use crate::engine::document::store::CollectionConfig;
    use nodedb_physical::physical_plan::StorageMode;
    use nodedb_types::CollectionType;
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
    let task = task_at(11);
    let db = task.request.database_id;
    let tenant = task.request.tenant_id;

    let schema = StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("email", ColumnType::String),
    ])
    .expect("strict schema");
    let mut stored = StoredCollection::new(tenant.as_u64(), "users", "owner");
    stored.database_id = db;
    stored.collection_type = CollectionType::strict(schema.clone());
    stored.declared_primary_key = vec!["id".into()];
    let constraints = collection_constraints(&stored);

    core.doc_configs.insert(
        (db, tenant, "users".to_string()),
        CollectionConfig::new("users").with_storage_mode(StorageMode::Strict { schema }),
    );
    let engine = core.get_crdt_engine(db, tenant).expect("engine");
    assert!(
        engine
            .set_collection_constraints("users", 1, constraints)
            .expect("install constraints")
    );
    engine.set_collection_policy_typed("users", nodedb_crdt::policy::CollectionPolicy::strict());

    let delta = user_delta(3, "doc-1", "a@y.com");
    let prov = provenance(1);
    let mut params = users_params("doc-1", &delta);
    params.peer_id = 3;
    params.provenance = Some(&prov);
    let response = core.execute_crdt_apply(&task, params);

    assert_eq!(response.status, Status::Error);
    assert!(
        matches!(
            response.error_code.as_deref(),
            Some(ErrorCode::SyncRejected { applied_seq: 1, provenance, .. })
                if *provenance == prov
        ),
        "expected terminal SyncRejected, got {:?}",
        response.error_code
    );
    assert_eq!(core.sync_hwm_value(9, 1), 1, "the mark must advance");
    assert!(
        core.crdt_engines
            .get(&(db, tenant))
            .is_some_and(|engine| !engine.row_exists("users", "doc-1"))
    );
    let entries = dead_letters(&mut core);
    assert_eq!(entries.len(), 1, "expected one dead-letter entry");
    assert_eq!(entries[0].peer_id, 3);
}

/// A schemaless CRDT collection with a declared PRIMARY KEY column in `fields`
/// admits a synced delta omitting that key (materialization carries the
/// document id) while rejecting an explicit NULL key with a dead letter.
#[test]
fn a_schemaless_keyed_collection_delta_without_primary_key_applies_and_rejects_null() {
    use crate::control::security::catalog::{StoredCollection, collection_constraints};
    use loro::LoroValue;
    use nodedb_types::CollectionType;

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
    let task = task_at(11);
    let db = task.request.database_id;
    let tenant = task.request.tenant_id;

    let mut stored = StoredCollection::new(tenant.as_u64(), "users", "owner");
    stored.database_id = db;
    stored.collection_type = CollectionType::document();
    stored.fields.push(("id".into(), "TEXT PRIMARY KEY".into()));
    stored.fields.push(("email".into(), "TEXT".into()));
    stored.declared_primary_key = vec!["id".into()];
    let constraints = collection_constraints(&stored);

    let engine = core.get_crdt_engine(db, tenant).expect("engine");
    assert!(
        engine
            .set_collection_constraints("users", 1, constraints)
            .expect("install constraints")
    );
    engine.set_collection_policy_typed("users", nodedb_crdt::policy::CollectionPolicy::strict());

    // Delta omitting `id` is admitted and advances the high-water mark.
    let omit_delta = user_delta(3, "doc-1", "a@y.com");
    let prov1 = provenance(1);
    let mut params1 = users_params("doc-1", &omit_delta);
    params1.peer_id = 3;
    params1.provenance = Some(&prov1);
    let resp1 = core.execute_crdt_apply(&task, params1);
    assert_eq!(resp1.status, Status::Ok, "got {:?}", resp1.error_code);
    assert_eq!(core.sync_hwm_value(9, 1), 1);

    // Delta with explicit `id: null` is rejected and dead-lettered.
    let source = nodedb_crdt::CrdtState::new(4).expect("source state");
    source
        .upsert(
            "users",
            "doc-2",
            &[
                ("id", LoroValue::Null),
                ("email", LoroValue::String("b@y.com".into())),
            ],
        )
        .expect("source write");
    let null_delta = source.export_snapshot().expect("source snapshot");
    let prov2 = provenance(2);
    let mut params2 = users_params("doc-2", &null_delta);
    params2.peer_id = 4;
    params2.provenance = Some(&prov2);
    let resp2 = core.execute_crdt_apply(&task_at(12), params2);
    assert_eq!(resp2.status, Status::Error);
    assert!(
        matches!(
            resp2.error_code.as_deref(),
            Some(ErrorCode::SyncRejected { applied_seq: 2, provenance, .. })
                if *provenance == prov2
        ),
        "expected terminal SyncRejected for explicit null PK, got {:?}",
        resp2.error_code
    );
    assert_eq!(core.sync_hwm_value(9, 1), 2);
    assert_eq!(dead_letters(&mut core).len(), 1);
}

#[test]
fn crdt_sync_apply_and_import_reject_foreign_database_collection_before_mutating() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) =
        crate::data::executor::core_loop::tests::make_core_with_dir(dir.path());
    let task = task_at(20);
    let prov = SyncProvenance {
        producer_id: 7,
        epoch: 1,
        stream_id: 1,
        seq: 1,
    };
    let mut params = users_params("b", &[]);
    params.collection = "db_999/users";
    params.provenance = Some(&prov);
    let resp = core.execute_crdt_apply(&task, params);
    assert_eq!(resp.status, crate::bridge::envelope::Status::Error);
    assert_eq!(core.sync_hwm_value(7, 1), 0);
    assert!(
        !core
            .crdt_engines
            .contains_key(&(task.request.database_id, task.request.tenant_id))
    );

    let mut params = users_params("b", &[]);
    params.collection = "db_999/users";
    params.provenance = None;
    let resp = core.execute_crdt_apply(&task, params);
    assert_eq!(resp.status, crate::bridge::envelope::Status::Error);
    assert!(
        !core
            .crdt_engines
            .contains_key(&(task.request.database_id, task.request.tenant_id))
    );

    let import_resp = core.execute_crdt_import_snapshot(
        &task,
        task.request.tenant_id.as_u64(),
        "db_999/users",
        &[],
    );
    assert_eq!(import_resp.status, crate::bridge::envelope::Status::Error);
    assert!(
        !core
            .crdt_engines
            .contains_key(&(task.request.database_id, task.request.tenant_id))
    );
}
