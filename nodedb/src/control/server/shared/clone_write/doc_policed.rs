// SPDX-License-Identifier: BUSL-1.1

//! Write-policy-gated copy-on-write interception for document clones.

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
    DocInsertMode, DocWriteKind, duplicate_doc_error, prune_skipped_doc_batch,
    retarget_point_surrogate, source_surrogate,
};
use super::entry::CloneWriteOutcome;
use super::policy::admit_doc_stored_body;
use super::probes::{ProbeTarget, fetch_source_row, fetch_target_row};
use super::util::{
    ShadowedClone, clone_engine_name, clone_write_requires_materialize,
    synthetic_affected_response, synthetic_empty_returning_response, write_err,
};

#[allow(clippy::too_many_arguments)]
pub(super) async fn intercept_policed(
    state: &SharedState,
    task: &mut PhysicalTask,
    identity: &AuthenticatedIdentity,
    tenant_id: TenantId,
    clone: &ShadowedClone,
    hidden: &HashSet<u32>,
    view: super::probes::SourceView<'_>,
    target: ProbeTarget<'_>,
    predicate: &[u8],
    kind: DocWriteKind,
) -> crate::Result<CloneWriteOutcome> {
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

    match kind {
        DocWriteKind::Update {
            document_id,
            surrogate,
        } => {
            if let Some(target_bytes) =
                fetch_target_row(state, identity, target, &document_id, surrogate)
                    .await
                    .map_err(|e| write_err(format!("clone write probe: {e}")))?
            {
                admit_doc_stored_body(
                    predicate,
                    &target_bytes,
                    &document_id,
                    &clone.desc,
                    tenant_id,
                    &clone.qualified,
                    &crs,
                )?;
                return Ok(CloneWriteOutcome::Passthrough);
            }
            let src = source_surrogate(state, tenant_id, clone, &document_id).await?;
            let source_row = match src.filter(|s| !hidden.contains(&s.as_u32())) {
                Some(s) => Some((
                    s,
                    copy_source_row(state, identity, view, &document_id, s)
                        .await
                        .map_err(|e| write_err(format!("clone write fetch source: {e}")))?,
                )),
                None => None,
            };
            let Some((src_surr, Some(source_row))) = source_row else {
                return Err(require_materialize(
                    "cannot update an unseen or absent row under a write policy on a shadowed clone",
                )?);
            };
            if admit_doc_stored_body(
                predicate,
                &source_row.body,
                &document_id,
                &clone.desc,
                tenant_id,
                &clone.qualified,
                &crs,
            )
            .is_err()
            {
                return Err(require_materialize(
                    "cannot update an unseen or absent row under a write policy on a shadowed clone",
                )?);
            }
            let target_surrogate = perform_clone_copyup(CopyUpParams {
                state,
                tenant_id,
                target_db_id: db_id,
                target_collection: &clone.coll_name,
                source_surrogate: src_surr,
                source_doc_id: document_id,
                source_row,
            })
            .await
            .map_err(|e| write_err(format!("clone copyup: {e}")))?;
            retarget_point_surrogate(&mut task.plan, target_surrogate);
            Ok(CloneWriteOutcome::Passthrough)
        }
        DocWriteKind::Delete {
            document_id,
            surrogate,
            has_returning,
        } => {
            if let Some(target_bytes) =
                fetch_target_row(state, identity, target, &document_id, surrogate)
                    .await
                    .map_err(|e| write_err(format!("clone write probe: {e}")))?
            {
                admit_doc_stored_body(
                    predicate,
                    &target_bytes,
                    &document_id,
                    &clone.desc,
                    tenant_id,
                    &clone.qualified,
                    &crs,
                )?;
                if let Some(src) = source_surrogate(state, tenant_id, clone, &document_id).await? {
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
            let src = source_surrogate(state, tenant_id, clone, &document_id).await?;
            let source_bytes = match src.filter(|s| !hidden.contains(&s.as_u32())) {
                Some(s) => fetch_source_row(state, identity, view, &document_id, s)
                    .await
                    .map_err(|e| write_err(format!("clone delete source probe: {e}")))?
                    .map(|bytes| (s, bytes)),
                None => None,
            };
            let Some((src_surr, src_bytes)) = source_bytes else {
                return Err(require_materialize(
                    "cannot delete an unseen or absent row under a write policy on a shadowed clone",
                )?);
            };
            if admit_doc_stored_body(
                predicate,
                &src_bytes,
                &document_id,
                &clone.desc,
                tenant_id,
                &clone.qualified,
                &crs,
            )
            .is_err()
            {
                return Err(require_materialize(
                    "cannot delete an unseen or absent row under a write policy on a shadowed clone",
                )?);
            }
            if has_returning {
                let Some(source_row) =
                    copy_source_row(state, identity, view, &document_id, src_surr)
                        .await
                        .map_err(|e| write_err(format!("clone delete fetch source: {e}")))?
                else {
                    return Err(require_materialize(
                        "source row is no longer visible to project under RETURNING",
                    )?);
                };
                let target_surrogate = perform_clone_copyup(CopyUpParams {
                    state,
                    tenant_id,
                    target_db_id: db_id,
                    target_collection: &clone.coll_name,
                    source_surrogate: src_surr,
                    source_doc_id: document_id,
                    source_row,
                })
                .await
                .map_err(|e| write_err(format!("clone delete copyup: {e}")))?;
                perform_clone_tombstone(TombstoneParams {
                    tenant_id,
                    state,
                    target_db_id: db_id,
                    target_collection: &clone.coll_name,
                    source_surrogate: src_surr,
                })
                .await
                .map_err(|e| write_err(format!("clone tombstone: {e}")))?;
                retarget_point_surrogate(&mut task.plan, target_surrogate);
                return Ok(CloneWriteOutcome::Passthrough);
            }
            perform_clone_tombstone(TombstoneParams {
                tenant_id,
                state,
                target_db_id: db_id,
                target_collection: &clone.coll_name,
                source_surrogate: src_surr,
            })
            .await
            .map_err(|e| write_err(format!("clone tombstone: {e}")))?;
            Ok(CloneWriteOutcome::Handled(synthetic_affected_response(
                state.next_request_id(),
                Lsn::new(0),
                1,
            )))
        }
        DocWriteKind::Insert {
            mode,
            has_returning,
            rows,
        } => {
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
                    if matches!(mode, DocInsertMode::Put | DocInsertMode::Upsert) {
                        admit_doc_stored_body(
                            predicate,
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
                    return Err(require_materialize(
                        "cannot decide write against an unseen or absent row under a write policy",
                    )?);
                };

                if admit_doc_stored_body(
                    predicate,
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
                                    .map_err(|e| {
                                        write_err(format!("clone upsert fetch source: {e}"))
                                    })?
                            else {
                                return Err(require_materialize(
                                    "source row is no longer visible to copy up under a write policy",
                                )?);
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
    }
}
