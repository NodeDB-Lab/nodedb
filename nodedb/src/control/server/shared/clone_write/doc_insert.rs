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
#[path = "doc_insert_tests.rs"]
mod tests;
