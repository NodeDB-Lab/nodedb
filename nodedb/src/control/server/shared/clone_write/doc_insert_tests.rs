use std::collections::HashSet;
use std::sync::Arc;

use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan, ValidTimeBounds};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
use nodedb_types::{
    CloneOrigin, CloneStatus, CollectionKey, DatabaseId, Lsn, QualifiedCollection, RlsWriteCheck,
    Surrogate, SystemTimeScope, TenantId,
};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::bridge::envelope::{Payload, Response, Status};
use crate::control::security::catalog::StoredCollection;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, DatabaseSet, Role};
use crate::wal::WalManager;

fn make_identity(tenant: TenantId, db: DatabaseId) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        1,
        "tester",
        tenant,
        AuthMethod::Trust,
        vec![Role::Superuser],
        Some(db),
        DatabaseSet::Some(smallvec::smallvec![db]),
    )
}

#[tokio::test]
async fn unpoliced_clone_insert_enforces_source_duplicates_and_if_absent() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("doc-insert.wal")).expect("wal"));
    let (dispatcher, mut sides) = Dispatcher::new(1, 16);
    let state = SharedState::new(dispatcher, wal).expect("state");
    let mut side = sides.pop().expect("side");

    let tenant_id = TenantId::new(1);
    let src_db = DatabaseId::new(1);
    let tgt_db = DatabaseId::new(2);

    state
        .credentials
        .catalog()
        .put_surrogate(
            CollectionKey::from_bare(src_db, "notes"),
            tenant_id,
            b"n_src",
            Surrogate::new(10),
        )
        .expect("bind source surrogate");
    state
        .credentials
        .catalog()
        .put_surrogate(
            CollectionKey::from_bare(tgt_db, "notes"),
            tenant_id,
            b"n_tgt",
            Surrogate::new(20),
        )
        .expect("bind target surrogate");

    let state_for_core = Arc::clone(&state);
    let core_task = tokio::spawn(async move {
        loop {
            while let Ok(req) = side.request_rx.try_pop() {
                let payload = match &req.inner.plan {
                    PhysicalPlan::Document(DocumentOp::PointGet {
                        collection,
                        document_id,
                        ..
                    }) if (collection.as_str() == "1/notes" && document_id == "n_src")
                        || (collection.as_str() == "2/notes" && document_id == "n_tgt") =>
                    {
                        Payload::from(vec![0x80u8])
                    }
                    _ => Payload::empty(),
                };
                side.response_tx
                    .try_push(crate::bridge::dispatch::BridgeResponse {
                        inner: Response {
                            request_id: req.inner.request_id,
                            status: Status::Ok,
                            attempt: 1,
                            partial: false,
                            payload,
                            watermark_lsn: Lsn::ZERO,
                            error_code: None,
                            stage_vote: None,
                            read_vshards: crate::types::ReadShards::new(),
                            write_set: Vec::new(),
                            read_surrogates: None,
                        },
                    })
                    .expect("response queue capacity");
            }
            state_for_core.poll_and_route_responses();
            tokio::task::yield_now().await;
        }
    });

    let identity = make_identity(tenant_id, tgt_db);
    let origin = CloneOrigin {
        source_database: src_db,
        source_collection: "notes".into(),
        as_of_lsn: Lsn::new(50),
        clone_created_at: Lsn::new(10),
        kv_surrogate_ceiling: None,
    };
    let mut desc = StoredCollection::stamped_for_test(1, "notes", "tester");
    desc.database_id = tgt_db;
    desc.cloned_from = Some(origin.clone());
    desc.clone_status = CloneStatus::Shadowed;
    let clone = ShadowedClone {
        coll_name: "notes".into(),
        qualified: "2/notes".into(),
        desc,
        origin,
        source_coll_qualified: "1/notes".into(),
    };
    let hidden = HashSet::new();
    let view = SourceView {
        tenant_id,
        source_db_id: src_db,
        source_coll_qualified: "1/notes",
        system_time: SystemTimeScope::Current,
        kv_surrogate_ceiling: None,
    };
    let target = ProbeTarget {
        tenant_id,
        db_id: tgt_db,
        collection_qualified: "2/notes",
        txn_id: None,
    };

    // 1. Plain INSERT over existing source key fails with 23505 duplicate error.
    let mut task_dup_src = PhysicalTask {
        tenant_id,
        vshard_id: crate::types::VShardId::new(0),
        database_id: tgt_db,
        plan: PhysicalPlan::Document(DocumentOp::PointInsert {
            collection: QualifiedCollection::new(tgt_db, "notes"),
            document_id: "n_src".into(),
            value: vec![0x80],
            if_absent: false,
            surrogate: Surrogate::new(21),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            valid_time: ValidTimeBounds::default(),
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    let dup_err = intercept_doc_insert(
        DocInsertCtx {
            state: &state,
            task: &mut task_dup_src,
            identity: &identity,
            tenant_id,
            clone: &clone,
            hidden: &hidden,
            view,
            target,
            predicate: None,
        },
        DocInsertPlan {
            mode: DocInsertMode::Insert { if_absent: false },
            has_returning: false,
            rows: vec![("n_src".into(), Some(Surrogate::new(21)))],
        },
    )
    .await
    .err()
    .expect("source key duplicate must be rejected");
    assert!(
        matches!(dup_err, crate::Error::RejectedConstraint { ref constraint, .. } if constraint == "unique"),
        "{dup_err:?}"
    );

    // 2. ON CONFLICT DO NOTHING on source key returns Handled 0 rows without tombstoning.
    let mut task_skip_all = task_dup_src.clone();
    let outcome = intercept_doc_insert(
        DocInsertCtx {
            state: &state,
            task: &mut task_skip_all,
            identity: &identity,
            tenant_id,
            clone: &clone,
            hidden: &hidden,
            view,
            target,
            predicate: None,
        },
        DocInsertPlan {
            mode: DocInsertMode::Insert { if_absent: true },
            has_returning: false,
            rows: vec![("n_src".into(), Some(Surrogate::new(21)))],
        },
    )
    .await
    .expect("if_absent skips existing source row");
    assert!(matches!(outcome, CloneWriteOutcome::Handled(_)));
    assert!(
        state
            .credentials
            .catalog()
            .list_clone_tombstones("2/notes")
            .expect("tombstones")
            .is_empty(),
        "if_absent must never tombstone existing source rows"
    );

    // 3. Batch ON CONFLICT DO NOTHING prunes existing source key and keeps fresh key.
    let mut task_batch = PhysicalTask {
        tenant_id,
        vshard_id: crate::types::VShardId::new(0),
        database_id: tgt_db,
        plan: PhysicalPlan::Document(DocumentOp::BatchInsert {
            collection: QualifiedCollection::new(tgt_db, "notes"),
            documents: vec![("n_src".into(), vec![0x80]), ("n_fresh".into(), vec![0x80])],
            if_absent: true,
            surrogates: vec![Surrogate::new(21), Surrogate::new(22)],
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            valid_times: vec![ValidTimeBounds::default(), ValidTimeBounds::default()],
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    let batch_outcome = intercept_doc_insert(
        DocInsertCtx {
            state: &state,
            task: &mut task_batch,
            identity: &identity,
            tenant_id,
            clone: &clone,
            hidden: &hidden,
            view,
            target,
            predicate: None,
        },
        DocInsertPlan {
            mode: DocInsertMode::Insert { if_absent: true },
            has_returning: false,
            rows: vec![
                ("n_src".into(), Some(Surrogate::new(21))),
                ("n_fresh".into(), Some(Surrogate::new(22))),
            ],
        },
    )
    .await
    .expect("batch if_absent succeeds");
    assert!(matches!(batch_outcome, CloneWriteOutcome::Passthrough));
    let PhysicalPlan::Document(DocumentOp::BatchInsert {
        documents,
        surrogates,
        valid_times,
        ..
    }) = &task_batch.plan
    else {
        panic!("expected BatchInsert");
    };
    assert_eq!(documents.len(), 1);
    assert_eq!(documents[0].0, "n_fresh");
    assert_eq!(surrogates, &[Surrogate::new(22)]);
    assert_eq!(valid_times.len(), 1);

    // 4. Plain INSERT over existing target key fails with 23505 duplicate error.
    let tgt_err = intercept_doc_insert(
        DocInsertCtx {
            state: &state,
            task: &mut task_dup_src,
            identity: &identity,
            tenant_id,
            clone: &clone,
            hidden: &hidden,
            view,
            target,
            predicate: None,
        },
        DocInsertPlan {
            mode: DocInsertMode::Insert { if_absent: false },
            has_returning: false,
            rows: vec![("n_tgt".into(), Some(Surrogate::new(20)))],
        },
    )
    .await
    .err()
    .expect("target key duplicate must be rejected");
    assert!(
        matches!(tgt_err, crate::Error::RejectedConstraint { ref constraint, .. } if constraint == "unique"),
        "{tgt_err:?}"
    );

    core_task.abort();
}
