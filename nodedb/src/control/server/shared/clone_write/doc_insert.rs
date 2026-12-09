// SPDX-License-Identifier: BUSL-1.1

//! Shared document INSERT / PUT / UPSERT interception on a `Shadowed` clone.
//!
//! Both the write-policy-gated (`doc_policed`) and unpoliced (`document`)
//! paths share this single routine so existence probes, `23505` duplicate
//! rejection, `ON CONFLICT DO NOTHING` (`if_absent`) batch pruning, source
//! tombstoning, and `UPSERT` copy-up behave uniformly.
//!
//! When `predicate` is `Some`, visible target/source rows are admitted against
//! the write predicate and unseen/absent source rows fail closed with `55006`.
//! When `predicate` is `None`, an absent row in both target and visible source
//! proceeds as a fresh insert.

use std::collections::HashSet;

use nodedb_types::{Lsn, Surrogate, TenantId};

use crate::control::clone::copyup::{CopyUpParams, perform_clone_copyup};
use crate::control::clone::tombstone::{TombstoneParams, perform_clone_tombstone};
use crate::control::crs_context::crs_context_for;
use crate::control::maintenance::clone_materializer::SourceRow;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;
use nodedb_physical::physical_task::PhysicalTask;

use super::copy_source::copy_source_row;
use super::document::{
    DocInsertMode, duplicate_doc_error, prune_skipped_doc_batch, source_surrogate,
};
use super::entry::CloneWriteOutcome;
use super::policy::admit_doc_stored_body;
use super::probes::{ProbeTarget, SourceView, fetch_source_row, fetch_target_row};
use super::util::{
    ShadowedClone, clone_engine_name, clone_write_requires_materialize,
    synthetic_affected_response, synthetic_empty_returning_response, write_err,
};

/// Shared context for clone-write insert/put/upsert interception.
pub(super) struct DocInsertCtx<'a> {
    pub state: &'a SharedState,
    pub task: &'a mut PhysicalTask,
    pub identity: &'a AuthenticatedIdentity,
    pub tenant_id: TenantId,
    pub clone: &'a ShadowedClone,
    pub hidden: &'a HashSet<u32>,
    pub view: SourceView<'a>,
    pub target: ProbeTarget<'a>,
    pub predicate: Option<&'a [u8]>,
}

/// Shared spec extracted from `DocWriteKind::Insert`.
pub(super) struct DocInsertPlan {
    pub mode: DocInsertMode,
    pub has_returning: bool,
    pub rows: Vec<(String, Option<Surrogate>)>,
}

/// Intercept a document `PointPut`, `PointInsert`, `BatchInsert`, `Upsert`, or
/// `BatchUpsert` targeting a `Shadowed`/`Materializing` clone.
pub(super) async fn intercept_doc_insert(
    ctx: DocInsertCtx<'_>,
    plan: DocInsertPlan,
) -> crate::Result<CloneWriteOutcome> {
    let DocInsertCtx {
        state,
        task,
        identity,
        tenant_id,
        clone,
        hidden,
        view,
        target,
        predicate,
    } = ctx;
    let DocInsertPlan {
        mode,
        has_returning,
        rows,
    } = plan;
    let db_id = target.db_id;
    let crs = crs_context_for(state);
    let require_materialize = |reason: &'static str| {
        clone_write_requires_materialize(
            state,
            db_id,
            &clone.coll_name,
            clone_engine_name(&clone.desc),
            reason,
        )
    };

    let mut tombstones: Vec<Surrogate> = Vec::new();
    let mut copyups: Vec<(String, Surrogate, SourceRow)> = Vec::new();
    let mut copyup_seen: HashSet<u32> = HashSet::new();
    let mut tombstone_seen: HashSet<u32> = HashSet::new();
    let mut skip_indices: HashSet<usize> = HashSet::new();

    for (idx, (document_id, target_surr)) in rows.iter().enumerate() {
        if let Some(target_bytes) =
            fetch_target_row(state, identity, target, document_id, *target_surr)
                .await
                .map_err(|e| write_err(format!("clone insert probe: {e}")))?
        {
            if let Some(pred) = predicate
                && matches!(mode, DocInsertMode::Put | DocInsertMode::Upsert)
            {
                admit_doc_stored_body(
                    pred,
                    &target_bytes,
                    document_id,
                    &clone.desc,
                    tenant_id,
                    &clone.qualified,
                    &crs,
                )?;
            }
            if matches!(mode, DocInsertMode::Insert { if_absent: false }) {
                return Err(duplicate_doc_error(&clone.qualified, document_id));
            }
            continue;
        }

        let src = source_surrogate(state, tenant_id, clone, document_id).await?;
        let visible_source = match src.filter(|s| !hidden.contains(&s.as_u32())) {
            Some(s) => fetch_source_row(state, identity, view, document_id, s)
                .await
                .map_err(|e| write_err(format!("clone insert source probe: {e}")))?
                .map(|bytes| (s, bytes)),
            None => None,
        };
        let Some((src_surr, src_bytes)) = visible_source else {
            if predicate.is_some() {
                return Err(require_materialize(
                    "cannot decide write against an unseen or absent row under a write policy",
                )?);
            }
            continue;
        };

        if let Some(pred) = predicate
            && admit_doc_stored_body(
                pred,
                &src_bytes,
                document_id,
                &clone.desc,
                tenant_id,
                &clone.qualified,
                &crs,
            )
            .is_err()
        {
            return Err(require_materialize(
                "cannot decide write against an unseen or absent row under a write policy",
            )?);
        }

        match mode {
            DocInsertMode::Insert { if_absent: false } => {
                return Err(duplicate_doc_error(&clone.qualified, document_id));
            }
            DocInsertMode::Insert { if_absent: true } => {
                skip_indices.insert(idx);
            }
            DocInsertMode::Put => {
                if tombstone_seen.insert(src_surr.as_u32()) {
                    tombstones.push(src_surr);
                }
            }
            DocInsertMode::Upsert => {
                if copyup_seen.insert(src_surr.as_u32()) {
                    let Some(source_row) =
                        copy_source_row(state, identity, view, document_id, src_surr)
                            .await
                            .map_err(|e| write_err(format!("clone upsert fetch source: {e}")))?
                    else {
                        if predicate.is_some() {
                            return Err(require_materialize(
                                "source row is no longer visible to copy up under a write policy",
                            )?);
                        }
                        continue;
                    };
                    copyups.push((document_id.clone(), src_surr, source_row));
                }
            }
        }
    }

    for (doc_id, src_surr, source_row) in copyups {
        perform_clone_copyup(CopyUpParams {
            state,
            tenant_id,
            target_db_id: db_id,
            target_collection: &clone.coll_name,
            source_surrogate: src_surr,
            source_doc_id: doc_id,
            source_row,
        })
        .await
        .map_err(|e| write_err(format!("clone upsert copyup: {e}")))?;
    }
    for src_surr in tombstones {
        perform_clone_tombstone(TombstoneParams {
            tenant_id,
            state,
            target_db_id: db_id,
            target_collection: &clone.coll_name,
            source_surrogate: src_surr,
        })
        .await
        .map_err(|e| write_err(format!("clone insert tombstone: {e}")))?;
    }
    if !skip_indices.is_empty() {
        if skip_indices.len() == rows.len() {
            let resp = if has_returning {
                synthetic_empty_returning_response(state.next_request_id())
            } else {
                synthetic_affected_response(state.next_request_id(), Lsn::new(0), 0)
            };
            return Ok(CloneWriteOutcome::Handled(resp));
        }
        prune_skipped_doc_batch(&mut task.plan, &skip_indices);
    }
    Ok(CloneWriteOutcome::Passthrough)
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan, ValidTimeBounds};
    use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
    use nodedb_types::{
        CloneOrigin, CloneStatus, CollectionKey, DatabaseId, Lsn, QualifiedCollection,
        RlsWriteCheck, Surrogate, SystemTimeScope, TenantId,
    };

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::bridge::envelope::{Payload, Response, Status};
    use crate::control::security::catalog::StoredCollection;
    use crate::control::security::identity::{
        AuthMethod, AuthenticatedIdentity, DatabaseSet, Role,
    };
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
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("doc-insert.wal")).expect("wal"),
        );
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
}
