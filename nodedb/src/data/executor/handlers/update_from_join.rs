// SPDX-License-Identifier: BUSL-1.1

//! Handler for `DocumentOp::UpdateFromJoin`: build a source join map, scan
//! the target and evaluate assignments into post-images, then write them or,
//! on the commit-time resolve pass, return matched rows for the expander to
//! rewrite into concrete `PointPut` ops without writing.

use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::doc_format;
use crate::data::executor::enforcement::materialized_sum::divergence::SumTargetCheck;
use crate::data::executor::handlers::rls_write_gate;
use crate::data::executor::task::ExecutionTask;
use crate::engine::document::store::StorageKey;

use super::update_from_join_write::WriteResolvedRowsCtx;

pub(in crate::data::executor) use super::update_from_join_types::ResolvedUpdateRow;
pub(in crate::data::executor) use super::update_from_join_types::UpdateFromJoinParams;

impl CoreLoop {
    /// Execute an `UPDATE target FROM source WHERE target.join_col = source.join_col` operation.
    pub(in crate::data::executor) fn execute_update_from_join(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        params: UpdateFromJoinParams<'_>,
    ) -> Response {
        let UpdateFromJoinParams {
            target_collection,
            source_label,
            source_alias,
            target_join_col,
            source_join_col,
            updates,
            target_filter_bytes,
            returning,
            resolve_only,
            source_rows,
            rls_filters,
            rls_write_check,
            resolved_sum_targets,
            declared_primary_key,
            target_cut,
        } = params;

        debug!(
            core = self.core_id,
            target = %target_collection,
            source = %source_label,
            resolve_only,
            "update from join"
        );

        // Index the shipped source rows by join key.
        let source_map = match super::join_source_map::JoinSource::build(
            "UPDATE ... FROM",
            source_label,
            source_join_col,
            source_rows,
        ) {
            Ok(m) => m,
            Err(e) => {
                return self.response_error(task, ErrorCode::from(e));
            }
        };

        // Check for strict storage mode on the target.
        let config_key = (
            task.request.database_id,
            crate::types::TenantId::new(tid),
            target_collection.to_string(),
        );
        let strict_schema = self.doc_configs.get(&config_key).and_then(|c| {
            if let nodedb_physical::physical_plan::StorageMode::Strict { ref schema } =
                c.storage_mode
            {
                Some(schema.clone())
            } else {
                None
            }
        });

        if source_map.is_empty() {
            // No source rows — nothing matches. The RESOLVE pass returns an
            // empty match set; the write path answers RETURNING or zero affected.
            if resolve_only {
                return self.encode_resolved_update_rows(task, Vec::new(), strict_schema.as_ref());
            }
            if let Some(spec) = returning {
                let identity_column =
                    self.identity_column(task.request.database_id.as_u64(), tid, target_collection);
                return self.stored_returning_response(
                    task,
                    spec,
                    rls_filters,
                    strict_schema.as_ref(),
                    &identity_column,
                    &[],
                );
            }
            return self.response_affected(task, 0);
        }

        // Phase 2: Deserialize target filters.
        let target_filters: Vec<ScanFilter> = if target_filter_bytes.is_empty() {
            Vec::new()
        } else {
            match zerompk::from_msgpack(target_filter_bytes) {
                Ok(f) => f,
                Err(e) => {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("deserialize target_filters: {e}"),
                        },
                    );
                }
            }
        };

        // The target reads each row's version at `target_cut` and lands a new
        // version at one system time for the whole statement, as a point
        // update does for its row.
        let mut sys_from = self.bitemporal_ordinal();

        // Scan the target, join, evaluate assignments, encode the post-image —
        // without writing. Shared by both the resolve pass and write path.
        let collect_rows = |core: &Self, sys_from: i64| {
            core.collect_update_from_join_rows(super::update_from_join_collect::CollectUpdateRows {
                task,
                tid,
                target_collection,
                source_alias,
                target_join_col,
                updates,
                source_map: &source_map,
                target_filters: &target_filters,
                strict_schema: strict_schema.as_ref(),
                config_key: &config_key,
                declared_primary_key,
                sys_from,
                target_cut,
            })
        };
        let mut rows = match collect_rows(&*self, sys_from) {
            Ok(r) => r,
            Err(e) => {
                return self.response_error(task, ErrorCode::from(e));
            }
        };

        // The statement's ordinal rises above the newest stored version of
        // every matched row. A raised ordinal re-encodes the post-images,
        // which carry it.
        {
            let keys: Vec<StorageKey> = rows.iter().map(|row| row.key).collect();
            let raised = match self.raised_rows_ordinal(
                sys_from,
                task.request.database_id.as_u64(),
                tid,
                target_collection,
                &keys,
            ) {
                Ok(ordinal) => ordinal,
                Err(e) => return self.response_error(task, ErrorCode::from(e)),
            };
            if raised != sys_from {
                sys_from = raised;
                rows = match collect_rows(&*self, sys_from) {
                    Ok(r) => r,
                    Err(e) => return self.response_error(task, ErrorCode::from(e)),
                };
            }
        }

        // RESOLVE pass: hand the matched rows back for COMMIT-time expansion.
        // No `sparse.put`, no vector re-index, no write-set, no events.
        if resolve_only {
            return self.encode_resolved_update_rows(task, rows, strict_schema.as_ref());
        }

        // Materialized-sum coverage check (leader-only): the plan's resolution
        // was derived from a resolve pass taken before this write pass, so the
        // join map or a row's join key may have moved since. Both images are
        // handed in, since a rewritten join key debits one target and credits
        // another. `updates` is empty: post-images are supplied, not re-derived.
        let sum_check = SumTargetCheck {
            database_id: task.request.database_id.as_u64(),
            tid,
            collection: target_collection,
            updates: &[],
            resolved: resolved_sum_targets,
        };
        // Gated so a target collection declaring no binding — nearly every one —
        // never decodes a pre-image or clones a post-image for this.
        if self.declares_materialized_sums(&sum_check) {
            let mut sum_images: Vec<serde_json::Value> = Vec::with_capacity(rows.len() * 2);
            for row in &rows {
                if let Some(old_doc) = self.decode_source_row(&sum_check, &row.old_body) {
                    sum_images.push(old_doc);
                }
                sum_images.push(row.doc.clone());
            }
            if self.sum_targets_diverged(&sum_check, &sum_images) {
                return self.response_error(task, ErrorCode::OllpRetryRequired);
            }
        }

        // Gate every matched row's pre-image and post-image on the target's
        // write policy before any write, so a rejected row can't leave rows
        // ahead of it rewritten or take over another owner's row.
        if rls_write_gate::requires_preimage_check(rls_write_check) {
            let identity_column =
                self.identity_column(task.request.database_id.as_u64(), tid, target_collection);
            let crs = self.crs_context();
            for row in &rows {
                let row_identity = row.key.to_identity();
                if let Err(e) = rls_write_gate::admit_stored_row(
                    rls_write_check,
                    rls_write_gate::GatedRow {
                        body: &row.old_body,
                        identity: &row_identity,
                        strict_schema: strict_schema.as_ref(),
                        identity_column: &identity_column,
                    },
                    tid,
                    target_collection,
                    &crs,
                ) {
                    return self.response_error(task, e);
                }
                if let Err(e) = rls_write_gate::admit_row(
                    rls_write_check,
                    &row.doc,
                    tid,
                    target_collection,
                    &crs,
                ) {
                    return self.response_error(task, e);
                }
            }
        }

        let database_id = task.request.database_id.as_u64();

        // Judge the complete resolved set before its atomic publication.
        let balanced_entries = {
            let images: Vec<(&[u8], &[u8])> = rows
                .iter()
                .map(|row| (row.old_body.as_slice(), row.body.as_slice()))
                .collect();
            self.balanced_entries_for_stored_updates(database_id, tid, target_collection, &images)
        };
        match balanced_entries {
            Ok(entries) => {
                if let Err(e) =
                    self.settle_balanced_entries(database_id, tid, target_collection, entries)
                {
                    return self.response_error(task, e);
                }
            }
            Err(e) => return self.response_error(task, e),
        }

        let outcome = match self.write_resolved_update_from_join_rows(
            task,
            WriteResolvedRowsCtx {
                tid,
                target_collection,
                resolved_sum_targets,
                strict_schema: strict_schema.as_ref(),
                declared_primary_key,
                returning,
                rls_filters,
                sys_from,
            },
            rows,
        ) {
            Ok(o) => o,
            Err(resp) => return resp,
        };

        debug!(affected = outcome.affected, "update from join committed");
        let mut response = self.response_with_payload(task, outcome.payload);
        response.write_set = outcome.write_set;
        response
    }

    /// Encode the resolve pass payload the expander rewrites into concrete
    /// `PointPut` ops. The pre-image travels too, since materialized-sum
    /// resolution needs the delta between images.
    fn encode_resolved_update_rows(
        &self,
        task: &ExecutionTask,
        rows: Vec<ResolvedUpdateRow>,
        strict_schema: Option<&nodedb_types::columnar::StrictSchema>,
    ) -> Response {
        let mut wire: Vec<crate::query::ResolvedUpdateRowWire> = Vec::with_capacity(rows.len());
        for r in rows {
            // Both images are decoded typed from their encoded bytes, so a
            // UUID, an instant, a decimal or bytes keeps its type on the wire.
            let typed_body = |bytes: &[u8], context: &str| {
                doc_format::decode_typed_document_or_binary_tuple(bytes, strict_schema, context)
                    .and_then(|doc| doc_format::encode_typed_resolved_body(&doc))
            };
            let (body, old_body) = match (
                typed_body(&r.body, "UPDATE ... FROM post-image"),
                typed_body(&r.old_body, "UPDATE ... FROM pre-image"),
            ) {
                (Ok(body), Ok(old_body)) => (body, old_body),
                (Err(e), _) | (_, Err(e)) => return self.response_error(task, e),
            };
            wire.push((
                r.key.to_string(),
                r.key.surrogate().as_u32(),
                body,
                old_body,
            ));
        }
        match zerompk::to_msgpack_vec(&wire) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!("update-from-join resolve encode: {e}"),
                },
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::{ReturningColumns, ReturningItem, ReturningSpec};

    use crate::bridge::envelope::Status;
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
    use crate::data::executor::response_codec::ReturningRowsReply;

    use super::UpdateFromJoinParams;

    #[test]
    fn empty_source_with_returning_answers_empty_rows_payload() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        let task = make_default_task();
        let returning = ReturningSpec {
            columns: ReturningColumns::Named(vec![
                ReturningItem::Column {
                    name: "id".into(),
                    alias: None,
                },
                ReturningItem::Column {
                    name: "n".into(),
                    alias: None,
                },
            ]),
            precommit: None,
        };
        let resp = core.execute_update_from_join(
            &task,
            1,
            UpdateFromJoinParams {
                target_collection: "tgt",
                source_label: "src",
                source_alias: "src",
                target_join_col: "id",
                source_join_col: "id",
                updates: &[],
                target_filter_bytes: &[],
                returning: Some(&returning),
                resolve_only: false,
                source_rows: &[],
                rls_filters: &[],
                rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
                resolved_sum_targets: &[],
                declared_primary_key: None,
                target_cut: Default::default(),
            },
        );
        assert_eq!(resp.status, Status::Ok, "{resp:?}");
        let decoded: ReturningRowsReply =
            zerompk::from_msgpack(resp.payload.as_bytes()).expect("RowsPayload");
        assert_eq!(decoded.columns, ["id", "n"]);
        assert!(decoded.rows.is_empty());

        let plain = core.execute_update_from_join(
            &task,
            1,
            UpdateFromJoinParams {
                target_collection: "tgt",
                source_label: "src",
                source_join_col: "id",
                source_alias: "src",
                target_join_col: "id",
                updates: &[],
                target_filter_bytes: &[],
                returning: None,
                resolve_only: false,
                source_rows: &[],
                rls_filters: &[],
                rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
                resolved_sum_targets: &[],
                declared_primary_key: None,
                target_cut: Default::default(),
            },
        );
        assert_eq!(plain.status, Status::Ok, "{plain:?}");
        let affected: std::collections::HashMap<String, i64> =
            zerompk::from_msgpack(plain.payload.as_bytes()).expect("affected map");
        assert_eq!(affected.get("affected"), Some(&0));
    }
}
