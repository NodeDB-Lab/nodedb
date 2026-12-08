// SPDX-License-Identifier: BUSL-1.1

//! Document engine CoW write interception.
//!
//! On a `Shadowed`/`Materializing` clone: UPDATE copies the source row up then
//! applies; DELETE tombstones the source surrogate; INSERT/PUT/UPSERT tombstones
//! or copies up after target/source preconditions pass.

use std::collections::HashSet;

use nodedb_types::{Lsn, Surrogate, TenantId};

use crate::control::clone::copyup::{CopyUpParams, perform_clone_copyup};
use crate::control::clone::tombstone::{TombstoneParams, perform_clone_tombstone};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::ddl_buffer::buffered_clone_suppressions;
use crate::control::state::SharedState;
use crate::types::TxnId;
use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};
use nodedb_physical::physical_task::PhysicalTask;

use super::copy_source::{clone_source_view, copy_source_row};
use super::entry::CloneWriteOutcome;
use super::policy::target_write_predicate;
use super::probes::{ProbeTarget, fetch_source_row, probe_row_in_target};
use super::util::{
    DeleteCopyUpParams, ShadowedClone, authorize_source_read, copyup_and_tombstone_delete,
    load_shadowed_clone, synthetic_affected_response, synthetic_empty_returning_response,
    write_err,
};

#[derive(Clone, Copy)]
pub(super) enum DocInsertMode {
    Put,
    Insert { if_absent: bool },
    Upsert,
}

pub(super) enum DocWriteKind {
    Update {
        document_id: String,
        surrogate: Option<Surrogate>,
    },
    Delete {
        document_id: String,
        surrogate: Option<Surrogate>,
        has_returning: bool,
    },
    Insert {
        mode: DocInsertMode,
        has_returning: bool,
        rows: Vec<(String, Option<Surrogate>)>,
    },
}

struct DocWrite {
    collection_qualified: String,
    kind: DocWriteKind,
}

fn classify(plan: &PhysicalPlan) -> Option<DocWrite> {
    match plan {
        PhysicalPlan::Document(DocumentOp::PointUpdate {
            collection,
            document_id,
            surrogate,
            ..
        }) => Some(DocWrite {
            collection_qualified: collection.as_str().to_string(),
            kind: DocWriteKind::Update {
                document_id: document_id.clone(),
                surrogate: *surrogate,
            },
        }),
        PhysicalPlan::Document(DocumentOp::PointDelete {
            collection,
            document_id,
            surrogate,
            returning,
            ..
        }) => Some(DocWrite {
            collection_qualified: collection.as_str().to_string(),
            kind: DocWriteKind::Delete {
                document_id: document_id.clone(),
                surrogate: *surrogate,
                has_returning: returning.is_some(),
            },
        }),
        PhysicalPlan::Document(DocumentOp::PointPut {
            collection,
            document_id,
            surrogate,
            returning,
            ..
        }) => Some(DocWrite {
            collection_qualified: collection.as_str().to_string(),
            kind: DocWriteKind::Insert {
                mode: DocInsertMode::Put,
                has_returning: returning.is_some(),
                rows: vec![(document_id.clone(), Some(*surrogate))],
            },
        }),
        PhysicalPlan::Document(DocumentOp::PointInsert {
            collection,
            document_id,
            if_absent,
            surrogate,
            returning,
            ..
        }) => Some(DocWrite {
            collection_qualified: collection.as_str().to_string(),
            kind: DocWriteKind::Insert {
                mode: DocInsertMode::Insert {
                    if_absent: *if_absent,
                },
                has_returning: returning.is_some(),
                rows: vec![(document_id.clone(), Some(*surrogate))],
            },
        }),
        PhysicalPlan::Document(DocumentOp::Upsert {
            collection,
            document_id,
            surrogate,
            returning,
            ..
        }) => Some(DocWrite {
            collection_qualified: collection.as_str().to_string(),
            kind: DocWriteKind::Insert {
                mode: DocInsertMode::Upsert,
                has_returning: returning.is_some(),
                rows: vec![(document_id.clone(), Some(*surrogate))],
            },
        }),
        PhysicalPlan::Document(DocumentOp::BatchInsert {
            collection,
            documents,
            if_absent,
            surrogates,
            returning,
            ..
        }) => Some(DocWrite {
            collection_qualified: collection.as_str().to_string(),
            kind: DocWriteKind::Insert {
                mode: DocInsertMode::Insert {
                    if_absent: *if_absent,
                },
                has_returning: returning.is_some(),
                rows: documents
                    .iter()
                    .enumerate()
                    .map(|(i, (id, _))| (id.clone(), surrogates.get(i).copied()))
                    .collect(),
            },
        }),
        PhysicalPlan::Document(DocumentOp::BatchUpsert {
            collection,
            documents,
            surrogates,
            returning,
            ..
        }) => Some(DocWrite {
            collection_qualified: collection.as_str().to_string(),
            kind: DocWriteKind::Insert {
                mode: DocInsertMode::Upsert,
                has_returning: returning.is_some(),
                rows: documents
                    .iter()
                    .enumerate()
                    .map(|(i, (id, _))| (id.clone(), surrogates.get(i).copied()))
                    .collect(),
            },
        }),
        _ => None,
    }
}

pub(super) async fn source_surrogate(
    state: &SharedState,
    tenant_id: TenantId,
    clone: &ShadowedClone,
    document_id: &str,
) -> crate::Result<Option<Surrogate>> {
    crate::control::server::surrogate_exchange::lookup_surrogate_routed(
        state,
        nodedb_types::CollectionKey::from_qualified_str(
            clone.origin.source_database,
            &clone.source_coll_qualified,
        )?,
        tenant_id,
        document_id.as_bytes(),
        crate::types::TraceId::ZERO,
    )
    .await
    .map_err(|e| write_err(format!("clone write source surrogate lookup: {e}")))
}

pub(super) fn retarget_point_surrogate(plan: &mut PhysicalPlan, target: Surrogate) {
    if let PhysicalPlan::Document(
        DocumentOp::PointUpdate { surrogate, .. } | DocumentOp::PointDelete { surrogate, .. },
    ) = plan
    {
        *surrogate = Some(target);
    }
}

pub(super) fn duplicate_doc_error(collection: &str, document_id: &str) -> crate::Error {
    crate::Error::RejectedConstraint {
        collection: collection.to_string(),
        constraint: "unique".to_string(),
        detail: format!(
            "duplicate key value '{document_id}' violates primary-key uniqueness on '{collection}'"
        ),
    }
}

pub(super) fn prune_skipped_doc_batch(plan: &mut PhysicalPlan, skip_indices: &HashSet<usize>) {
    if skip_indices.is_empty() {
        return;
    }
    if let PhysicalPlan::Document(DocumentOp::BatchInsert {
        documents,
        surrogates,
        valid_times,
        ..
    }) = plan
    {
        let keep = |idx: &usize| !skip_indices.contains(idx);
        *documents = documents
            .iter()
            .enumerate()
            .filter(|(i, _)| keep(i))
            .map(|(_, d)| d.clone())
            .collect();
        *surrogates = surrogates
            .iter()
            .enumerate()
            .filter(|(i, _)| keep(i))
            .map(|(_, s)| *s)
            .collect();
        *valid_times = valid_times
            .iter()
            .enumerate()
            .filter(|(i, _)| keep(i))
            .map(|(_, v)| *v)
            .collect();
    }
}

/// Handle Document CoW write interception. Inside transaction `txn_id` the
/// presence probes read its overlay, and a source row the transaction already
/// tombstoned or copied up counts as gone from the source.
pub(super) async fn intercept_doc_clone_write(
    state: &SharedState,
    task: &mut PhysicalTask,
    identity: &AuthenticatedIdentity,
    tenant_id: TenantId,
    txn_id: Option<TxnId>,
) -> crate::Result<CloneWriteOutcome> {
    let Some(write) = classify(&task.plan) else {
        return Ok(CloneWriteOutcome::Passthrough);
    };

    let db_id = task.database_id;
    let Some(clone) = load_shadowed_clone(
        state,
        tenant_id,
        db_id,
        &write.collection_qualified,
        "clone write",
    )?
    else {
        return Ok(CloneWriteOutcome::Passthrough);
    };

    authorize_source_read(state, identity, &clone.origin)?;
    let write_predicate = target_write_predicate(
        state,
        identity,
        tenant_id,
        db_id,
        &clone.qualified,
        &task.plan,
    )?;

    let catalog = state.credentials.catalog();
    let mut hidden = buffered_clone_suppressions(&clone.qualified).surrogates;
    hidden.extend(
        catalog
            .list_clone_tombstones(&clone.qualified)
            .map_err(|e| write_err(format!("clone write: tombstone list: {e}")))?,
    );
    hidden.extend(
        catalog
            .list_clone_copyups(&clone.qualified)
            .map_err(|e| write_err(format!("clone write: copyup list: {e}")))?,
    );
    let view = clone_source_view(
        state,
        tenant_id,
        &clone.origin,
        clone.desc.bitemporal,
        &clone.source_coll_qualified,
    );
    let target = ProbeTarget {
        tenant_id,
        db_id,
        collection_qualified: &write.collection_qualified,
        txn_id,
    };

    let Some(predicate) = write_predicate else {
        return intercept_unpoliced(
            state, task, identity, tenant_id, &clone, &hidden, view, target, write.kind,
        )
        .await;
    };
    super::doc_policed::intercept_policed(
        state, task, identity, tenant_id, &clone, &hidden, view, target, &predicate, write.kind,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn intercept_unpoliced(
    state: &SharedState,
    task: &mut PhysicalTask,
    identity: &AuthenticatedIdentity,
    tenant_id: TenantId,
    clone: &ShadowedClone,
    hidden: &HashSet<u32>,
    view: super::probes::SourceView<'_>,
    target: ProbeTarget<'_>,
    kind: DocWriteKind,
) -> crate::Result<CloneWriteOutcome> {
    let db_id = target.db_id;
    match kind {
        DocWriteKind::Insert { rows, .. } => {
            for (document_id, _) in rows {
                let Some(surrogate) =
                    source_surrogate(state, tenant_id, clone, &document_id).await?
                else {
                    continue;
                };
                perform_clone_tombstone(TombstoneParams {
                    tenant_id,
                    state,
                    target_db_id: db_id,
                    target_collection: &clone.coll_name,
                    source_surrogate: surrogate,
                })
                .await
                .map_err(|e| write_err(format!("clone insert tombstone: {e}")))?;
            }
            Ok(CloneWriteOutcome::Passthrough)
        }
        DocWriteKind::Delete {
            document_id,
            surrogate,
            has_returning,
        } => {
            let row_in_target =
                probe_row_in_target(state, identity, target, &document_id, surrogate)
                    .await
                    .map_err(|e| write_err(format!("clone write probe: {e}")))?;
            let src = source_surrogate(state, tenant_id, clone, &document_id).await?;
            if row_in_target {
                if let Some(src) = src {
                    perform_clone_tombstone(TombstoneParams {
                        tenant_id,
                        state,
                        target_db_id: db_id,
                        target_collection: &clone.coll_name,
                        source_surrogate: src,
                    })
                    .await
                    .map_err(|e| write_err(format!("clone tombstone: {e}")))?;
                }
                return Ok(CloneWriteOutcome::Passthrough);
            }
            if has_returning {
                let Some(src_surr) = src.filter(|s| !hidden.contains(&s.as_u32())) else {
                    return Ok(CloneWriteOutcome::Handled(
                        synthetic_empty_returning_response(state.next_request_id()),
                    ));
                };
                let Some(source_row) =
                    copy_source_row(state, identity, view, &document_id, src_surr)
                        .await
                        .map_err(|e| write_err(format!("clone delete fetch source: {e}")))?
                else {
                    return Ok(CloneWriteOutcome::Handled(
                        synthetic_empty_returning_response(state.next_request_id()),
                    ));
                };
                return copyup_and_tombstone_delete(
                    DeleteCopyUpParams {
                        state,
                        tenant_id,
                        target_db_id: db_id,
                        target_collection: &clone.coll_name,
                        source_surrogate: src_surr,
                        document_id,
                        source_row,
                    },
                    &mut task.plan,
                )
                .await;
            }
            if let Some(src) = src {
                perform_clone_tombstone(TombstoneParams {
                    tenant_id,
                    state,
                    target_db_id: db_id,
                    target_collection: &clone.coll_name,
                    source_surrogate: src,
                })
                .await
                .map_err(|e| write_err(format!("clone tombstone: {e}")))?;
            }
            let source_row = match src.filter(|s| !hidden.contains(&s.as_u32())) {
                Some(s) => fetch_source_row(state, identity, view, &document_id, s)
                    .await
                    .map_err(|e| write_err(format!("clone delete source probe: {e}")))?,
                None => None,
            };
            Ok(CloneWriteOutcome::Handled(synthetic_affected_response(
                state.next_request_id(),
                Lsn::new(0),
                u64::from(source_row.is_some()),
            )))
        }
        DocWriteKind::Update {
            document_id,
            surrogate,
        } => {
            if probe_row_in_target(state, identity, target, &document_id, surrogate)
                .await
                .map_err(|e| write_err(format!("clone write probe: {e}")))?
            {
                return Ok(CloneWriteOutcome::Passthrough);
            }
            let Some(src) = source_surrogate(state, tenant_id, clone, &document_id).await? else {
                return Ok(CloneWriteOutcome::Passthrough);
            };
            if hidden.contains(&src.as_u32()) {
                return Ok(CloneWriteOutcome::Passthrough);
            }
            let Some(source_row) = copy_source_row(state, identity, view, &document_id, src)
                .await
                .map_err(|e| write_err(format!("clone write fetch source: {e}")))?
            else {
                return Ok(CloneWriteOutcome::Passthrough);
            };
            let target_surrogate = perform_clone_copyup(CopyUpParams {
                state,
                tenant_id,
                target_db_id: db_id,
                target_collection: &clone.coll_name,
                source_surrogate: src,
                source_doc_id: document_id,
                source_row,
            })
            .await
            .map_err(|e| write_err(format!("clone copyup: {e}")))?;
            retarget_point_surrogate(&mut task.plan, target_surrogate);
            Ok(CloneWriteOutcome::Passthrough)
        }
    }
}
