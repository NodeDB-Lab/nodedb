// SPDX-License-Identifier: BUSL-1.1

//! Shared MERGE plan layer: classify the target/source rows into resolved
//! UPDATE/DELETE/INSERT arms without writing. Shared by the RESOLVE and APPLY
//! passes so both derive an identical action set.

use std::collections::HashSet;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::doc_format;
use crate::data::executor::doc_format::encode_typed_resolved_body as encode_doc_body;
use crate::data::executor::handlers::transaction::redo_apply::fit_stored_rewrite;
use crate::engine::document::store::{RowIdentity, StorageKey};
use nodedb_physical::physical_plan::document::merge_types::{
    MergeActionOp, MergeClauseKind as MergeClauseKindOp, MergeClauseOp,
};

use super::super::identity_guard::IdentitySnapshot;
use super::super::join_source_map::JoinSource;
use super::super::merge::MergeParams;
use super::super::merge_helpers::{
    MergeTarget, build_insert_doc, build_merged, build_update_doc, find_arm,
};

/// A matched / not-matched-by-source UPDATE arm resolved to a rewrite.
pub(in crate::data::executor) struct MergeUpdate {
    /// Existing target row's storage key.
    pub(in crate::data::executor) key: StorageKey,
    /// Post-update document as MessagePack (pre-strict-encoding).
    pub(in crate::data::executor) body: Vec<u8>,
    /// The target row as it stood BEFORE the arm, as MessagePack. An UPDATE
    /// arm's materialized-sum delta is the difference between the two images —
    /// without both, the arm's whole new value gets credited on top.
    pub(in crate::data::executor) old_body: Vec<u8>,
    /// The fields the arm assigns. Typeguards judge them and the fields a
    /// guard injects.
    pub(in crate::data::executor) assigned: Vec<String>,
    /// The row's place in the join's output order (see [`MergePlanActions`]).
    pub(in crate::data::executor) ordinal: u64,
}

/// A matched / not-matched-by-source DELETE arm resolved to a removal.
pub(in crate::data::executor) struct MergeDelete {
    pub(in crate::data::executor) key: StorageKey,
    /// The deleted target row as MessagePack, so the Control-Plane expander can
    /// extract its primary key when rewriting the delete into a concrete
    /// `PointDelete` for an in-transaction MERGE at COMMIT.
    pub(in crate::data::executor) body: Vec<u8>,
    /// The row's place in the join's output order (see [`MergePlanActions`]).
    pub(in crate::data::executor) ordinal: u64,
}

/// A NOT-MATCHED INSERT arm resolved to a new row.
pub(in crate::data::executor) struct MergeInsert {
    /// The source row's id (its position in the shipped source) — the key
    /// the orchestrator's surrogate map is keyed by. Unique per row, NULL
    /// join keys included.
    pub(in crate::data::executor) join_key: String,
    /// New document as MessagePack (pre-strict-encoding).
    pub(in crate::data::executor) body: Vec<u8>,
    /// The row's place in the join's output order (see [`MergePlanActions`]).
    pub(in crate::data::executor) ordinal: u64,
}

/// Resolved target-row action returned by [`CoreLoop::classify_merge_target_row`].
pub(in crate::data::executor) enum MergeTargetAction {
    Update(MergeUpdate),
    Delete(MergeDelete),
}

/// Shared read-only context for per-row MERGE classification.
pub(in crate::data::executor) struct MergeRowCtx<'a> {
    pub target_collection: &'a str,
    pub source_alias: &'a str,
    pub target_join_col: &'a str,
    pub clauses: &'a [MergeClauseOp],
    pub strict_schema: &'a Option<nodedb_types::columnar::StrictSchema>,
    pub identity_column: &'a str,
    pub config_key: &'a (crate::types::DatabaseId, crate::types::TenantId, String),
    pub declared_primary_key: Option<&'a str>,
    pub total_source_rows: u64,
    pub crs: &'a nodedb_crs::CrsContext<'a>,
}

/// The full resolved action set of a MERGE against a consistent read snapshot.
///
/// Each arm carries its row's ordinal in the join's output order, the order
/// PostgreSQL answers `RETURNING` rows in: a row a source row joined, or a
/// source row no target row joined, takes the source row's position. A
/// target row no source row joined follows every source row, in target
/// order.
pub(super) struct MergePlanActions {
    pub(super) updates: Vec<MergeUpdate>,
    pub(super) deletes: Vec<MergeDelete>,
    pub(super) inserts: Vec<MergeInsert>,
}

/// Extract `column` from a decoded target document, falling back to the
/// trailing segment of a dotted column name (`alias.field`).
fn target_join_field<'a>(
    row: &'a nodedb_types::Value,
    column: &str,
) -> Option<&'a nodedb_types::Value> {
    if let Some(v) = row.get(column) {
        return Some(v);
    }
    column.rsplit_once('.').and_then(|(_, bare)| row.get(bare))
}

/// A stored target row: its typed value, which an arm's body is built
/// from, and its JSON, which arm selection and expressions read.
struct DecodedTarget {
    typed: nodedb_types::Value,
    doc: serde_json::Value,
}

/// Decode a stored target row, with its identity injected under
/// `identity_column` for a schemaless row whose body lacks that column. Fails
/// rather than skipping — a row the classifier can't read is not "absent",
/// and treating it as absent inserts a duplicate of a row that already exists.
///
/// A schemaless row that lacks its identity column carries its identity only
/// in the row's storage key, never in the body — so a MERGE arm's condition
/// on that column, matched by [`find_arm`], must see the row's client-visible
/// identity injected here, never the raw storage key. A declared-key row
/// holds its key and gains no `id`. A strict row surfaces its key as a real
/// tuple column, so injection only runs on the schemaless arm.
fn decode_target(
    identity: &RowIdentity,
    bytes: &[u8],
    strict_schema: &Option<nodedb_types::columnar::StrictSchema>,
    identity_column: &str,
) -> crate::Result<DecodedTarget> {
    let mut typed = doc_format::decode_typed_document_or_binary_tuple(
        bytes,
        strict_schema.as_ref(),
        "MERGE target row",
    )?;
    if strict_schema.is_none()
        && let nodedb_types::Value::Object(obj) = &mut typed
        && !obj.contains_key(identity_column)
    {
        obj.insert(
            identity_column.to_string(),
            nodedb_types::Value::String(identity.as_str().to_string()),
        );
    }
    let doc = serde_json::Value::from(typed.clone());
    Ok(DecodedTarget { typed, doc })
}

impl CoreLoop {
    /// Classify a MERGE against a point-in-time snapshot without writing.
    /// Shared by [`Self::execute_merge_resolve`] and
    /// [`Self::execute_merge_apply`] so both derive an identical action set.
    /// `txn_id` classifies against base ∪ overlay; `None` is base only.
    pub(super) fn collect_merge_plan(
        &self,
        database_id: u64,
        tid: u64,
        txn_id: Option<crate::types::TxnId>,
        params: &MergeParams<'_>,
    ) -> crate::Result<MergePlanActions> {
        let source = super::super::join_source_map::JoinSource::build(
            "MERGE",
            params.source_label,
            params.source_join_col,
            params.source_rows,
        )?;
        let strict_schema = self.merge_strict_schema(database_id, tid, params.target_collection);
        let target_docs = self.collect_target_docs(
            database_id,
            tid,
            params.target_collection,
            txn_id,
            params.target_cut,
        )?;
        let identity_column = self.identity_column(database_id, tid, params.target_collection);
        let config_key = (
            crate::types::DatabaseId::new(database_id),
            crate::types::TenantId::new(tid),
            params.target_collection.to_string(),
        );

        let mut updates: Vec<MergeUpdate> = Vec::new();
        let mut deletes: Vec<MergeDelete> = Vec::new();
        let mut matched_source_rows: HashSet<u64> = HashSet::new();
        let crs = self.crs_context();
        let row_ctx = MergeRowCtx {
            target_collection: params.target_collection,
            source_alias: params.source_alias,
            target_join_col: params.target_join_col,
            clauses: params.clauses,
            strict_schema: &strict_schema,
            identity_column: &identity_column,
            config_key: &config_key,
            declared_primary_key: params.declared_primary_key,
            total_source_rows: u64::try_from(source.rows().len()).unwrap_or(u64::MAX),
            crs: &crs,
        };

        for (position, (key, bytes)) in target_docs.iter().enumerate() {
            let (matched_idx, action) =
                self.classify_merge_target_row(&row_ctx, &source, *key, bytes, position)?;
            if let Some(idx) = matched_idx {
                matched_source_rows.insert(idx);
            }
            match action {
                Some(MergeTargetAction::Update(u)) => updates.push(u),
                Some(MergeTargetAction::Delete(d)) => deletes.push(d),
                None => {}
            }
        }

        // Unmatched source rows -> NOT-MATCHED INSERT arms. A source row whose
        // join key is NULL matches no target row, so it is NOT MATCHED too.
        let mut inserts: Vec<MergeInsert> = Vec::new();
        for source_row in source.rows() {
            let src_idx = u64::try_from(source_row.index).unwrap_or(u64::MAX);
            if matched_source_rows.contains(&src_idx) {
                continue;
            }
            if let Some(ins) = classify_merge_insert_row(
                params.clauses,
                params.source_alias,
                &crs,
                src_idx,
                &source_row.doc,
            )? {
                inserts.push(ins);
            }
        }

        Ok(MergePlanActions {
            updates,
            deletes,
            inserts,
        })
    }

    /// Classify one MERGE target row against `source` (and evaluate
    /// `WHEN MATCHED` / `WHEN NOT MATCHED BY SOURCE` arms).
    /// Returns `(matched_source_index, Option<MergeTargetAction>)`.
    pub(in crate::data::executor) fn classify_merge_target_row(
        &self,
        ctx: &MergeRowCtx<'_>,
        source: &JoinSource,
        key: StorageKey,
        bytes: &[u8],
        not_matched_pos: usize,
    ) -> crate::Result<(Option<u64>, Option<MergeTargetAction>)> {
        let identity = key.to_identity();
        let target = decode_target(&identity, bytes, ctx.strict_schema, ctx.identity_column)?;
        let (arm_kind, matched_idx, source_doc, ordinal): (
            MergeClauseKindOp,
            Option<u64>,
            &serde_json::Value,
            u64,
        ) = if let Some(source_row) =
            source.probe(target_join_field(&target.typed, ctx.target_join_col))?
        {
            let idx = u64::try_from(source_row.index).unwrap_or(u64::MAX);
            (MergeClauseKindOp::Matched, Some(idx), &source_row.doc, idx)
        } else {
            let ord = ctx
                .total_source_rows
                .saturating_add(u64::try_from(not_matched_pos).unwrap_or(u64::MAX));
            (
                MergeClauseKindOp::NotMatchedBySource,
                None,
                &serde_json::Value::Null,
                ord,
            )
        };
        let action =
            self.eval_merge_target_arm(ctx, key, bytes, &target, arm_kind, source_doc, ordinal)?;
        Ok((matched_idx, action))
    }

    /// Classify one MERGE target row whose join key is already known to match
    /// no source row (such as a NULL or missing join key) under
    /// `WHEN NOT MATCHED BY SOURCE`.
    pub(in crate::data::executor) fn classify_merge_target_not_matched_by_source(
        &self,
        ctx: &MergeRowCtx<'_>,
        key: StorageKey,
        bytes: &[u8],
        not_matched_pos: usize,
    ) -> crate::Result<Option<MergeTargetAction>> {
        let identity = key.to_identity();
        let target = decode_target(&identity, bytes, ctx.strict_schema, ctx.identity_column)?;
        let ordinal = ctx
            .total_source_rows
            .saturating_add(u64::try_from(not_matched_pos).unwrap_or(u64::MAX));
        self.eval_merge_target_arm(
            ctx,
            key,
            bytes,
            &target,
            MergeClauseKindOp::NotMatchedBySource,
            &serde_json::Value::Null,
            ordinal,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn eval_merge_target_arm(
        &self,
        ctx: &MergeRowCtx<'_>,
        key: StorageKey,
        bytes: &[u8],
        target: &DecodedTarget,
        arm_kind: MergeClauseKindOp,
        source_doc: &serde_json::Value,
        ordinal: u64,
    ) -> crate::Result<Option<MergeTargetAction>> {
        let target_doc = &target.doc;
        let context = if arm_kind == MergeClauseKindOp::Matched {
            build_merged(target_doc, source_doc, ctx.source_alias)
        } else {
            target_doc.clone()
        };

        let Some(arm) = find_arm(ctx.clauses, arm_kind, &context, ctx.crs)? else {
            return Ok(None);
        };
        match &arm.action {
            MergeActionOp::Update { updates: upd } => {
                let pk = if ctx.strict_schema.is_none() {
                    ctx.declared_primary_key
                } else {
                    None
                };
                let mut updated = build_update_doc(
                    ctx.target_collection,
                    MergeTarget {
                        typed: &target.typed,
                        doc: target_doc,
                    },
                    source_doc,
                    ctx.source_alias,
                    upd,
                    pk,
                    ctx.crs,
                )?;
                IdentitySnapshot::capture(
                    ctx.strict_schema.as_ref(),
                    ctx.declared_primary_key,
                    upd,
                    target_doc,
                )
                .check_unchanged(
                    ctx.target_collection,
                    &serde_json::Value::from(updated.clone()),
                )?;
                let assigned = crate::data::executor::handlers::write_body::assigned_names(upd);
                if let nodedb_types::Value::Object(fields) = &mut updated
                    && let Some(schema) = self.write_rewrite_schema(ctx.config_key, bytes)?
                {
                    fit_stored_rewrite(schema, fields, &assigned);
                }
                Ok(Some(MergeTargetAction::Update(MergeUpdate {
                    key,
                    body: encode_doc_body(&updated)?,
                    old_body: encode_doc_body(&target.typed)?,
                    assigned,
                    ordinal,
                })))
            }
            MergeActionOp::Delete => Ok(Some(MergeTargetAction::Delete(MergeDelete {
                key,
                body: encode_doc_body(&target.typed)?,
                ordinal,
            }))),
            MergeActionOp::Insert { .. } | MergeActionOp::DoNothing => Ok(None),
        }
    }
}

/// Evaluate `WHEN NOT MATCHED` for one unmatched source row.
pub(in crate::data::executor) fn classify_merge_insert_row(
    clauses: &[MergeClauseOp],
    source_alias: &str,
    crs: &nodedb_crs::CrsContext<'_>,
    source_index: u64,
    source_doc: &serde_json::Value,
) -> crate::Result<Option<MergeInsert>> {
    // Arm conditions read source fields qualified as `<source_alias>.<col>`,
    // matching `build_insert_doc` and the planner's `ColumnNaming::JoinWriteRow`.
    let context = build_merged(
        &serde_json::Value::Object(Default::default()),
        source_doc,
        source_alias,
    );
    if let Some(arm) = find_arm(clauses, MergeClauseKindOp::NotMatched, &context, crs)?
        && let MergeActionOp::Insert { columns, values } = &arm.action
    {
        let body = encode_doc_body(&build_insert_doc(
            columns,
            values,
            source_doc,
            source_alias,
            crs,
        )?)?;
        return Ok(Some(MergeInsert {
            join_key: source_index.to_string(),
            body,
            ordinal: source_index,
        }));
    }
    Ok(None)
}

#[cfg(test)]
#[path = "plan_tests.rs"]
mod tests;
