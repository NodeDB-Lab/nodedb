// SPDX-License-Identifier: BUSL-1.1

//! Columnar UPDATE and DELETE handlers for plain/spatial collections.
//!
//! Uses `nodedb-columnar`'s `MutationEngine` for full mutation support
//! (PK index, delete bitmaps, WAL records). The per-row apply, including
//! the R-tree cascade for spatial collections, is shared with the
//! resolved-row-set handlers through `columnar_mutation_apply.rs`.

use nodedb_physical::physical_plan::{ReturningSpec, UpdateValue};
use nodedb_types::Value;
use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::bridge::scan_filter::decode_scan_filters;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_mutation_apply::ColumnarDeleteMode;
use crate::data::executor::handlers::columnar_resolve::{
    ResolveDeleteRowsParams, ResolveUpdateRowsParams,
};
use crate::data::executor::handlers::columnar_row_key::ColumnarKeyColumns;
use crate::data::executor::handlers::transaction::undo::UndoEntry;
use crate::data::executor::task::ExecutionTask;

/// The target and context of one columnar UPDATE or DELETE statement.
pub(in crate::data::executor) struct ColumnarDml<'a> {
    pub collection: &'a str,
    /// Serialized `Vec<ScanFilter>` selecting the rows.
    pub filter_bytes: &'a [u8],
    /// The system time the statement stamps, when the caller carries one.
    pub system_from: Option<i64>,
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    pub returning: Option<&'a ReturningSpec>,
    pub rls_filters: &'a [u8],
}

impl CoreLoop {
    /// Handle columnar UPDATE: match the current rows, flushed and in the
    /// memtable, and apply the field updates to each match.
    /// Returns `{"affected": N}` as JSON payload.
    ///
    /// When `undo_log` is `Some` (the durable COMMIT-replay path inside a
    /// transaction batch), the pre-image of every mutated row is captured into
    /// a [`UndoEntry::ColumnarUpdate`] so a sibling sub-plan failing later in
    /// the same COMMIT can reverse this update. On the autocommit path it is
    /// `None` (no batch to roll back).
    pub(in crate::data::executor) fn execute_columnar_update(
        &mut self,
        task: &ExecutionTask,
        dml: ColumnarDml<'_>,
        updates: &[(String, UpdateValue)],
        undo_log: Option<&mut Vec<UndoEntry>>,
    ) -> Response {
        let ColumnarDml {
            collection,
            filter_bytes,
            system_from,
            rls_write_check,
            returning,
            rls_filters,
        } = dml;
        debug!(core = self.core_id, %collection, "columnar update");

        let key = (
            task.request.database_id,
            task.request.tenant_id,
            collection.to_string(),
        );
        let engine = match self.columnar_engines.get(&key) {
            Some(e) => e,
            None => {
                if self.doc_configs.contains_key(&key) {
                    if let Err(e) = decode_scan_filters(filter_bytes, "columnar UPDATE filter") {
                        return self.response_error(task, e);
                    }
                    return self.columnar_dml_response(task, 0, returning, rls_filters, None, &[]);
                }
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("columnar engine not found for collection '{collection}'"),
                    },
                );
            }
        };

        // Match the current rows against the filter predicates, then apply
        // the updates through the PK-based MutationEngine (delete + re-insert).
        let schema = engine.schema().clone();
        let row_count_before = engine.memtable().row_count();
        let key_columns = match ColumnarKeyColumns::require(&schema, "UPDATE") {
            Ok(cols) => cols,
            Err(e) => return self.response_error(task, e),
        };

        // A filter that does not decode refuses the statement. Read as no
        // filter, it would update every row.
        let filter_predicates = match decode_scan_filters(filter_bytes, "columnar UPDATE filter") {
            Ok(filters) => filters,
            Err(e) => return self.response_error(task, e),
        };

        // Resolve every matching row's post-image, and let the write policy
        // decide all of them, BEFORE any row is mutated. The post-image is what
        // the policy governs and it exists only once the assignments have been
        // applied, so the check cannot happen earlier — and it must happen for
        // the whole statement before the first `engine.update`, or a rejection
        // partway through would leave the rows ahead of it already changed with
        // no way for the caller to see or undo that. Shared with
        // `execute_columnar_resolve_dml`, which reports this same selection
        // instead of applying it.
        //
        // An expression assignment evaluates against each row's pre-image, and
        // each post-image meets the declared column rule inside the resolve. A
        // failed evaluation or a value past a declared width refuses the
        // statement whole.
        let pending = match self.resolve_columnar_update_rows(ResolveUpdateRowsParams {
            key: &key,
            schema: &schema,
            key_columns: &key_columns,
            filter_predicates: &filter_predicates,
            updates,
            rls_write_check,
            tid: task.request.tenant_id.as_u64(),
            collection,
        }) {
            Ok(rows) => rows,
            Err(e) => return self.response_error(task, e),
        };
        // Undo capture (only on the durable COMMIT-replay path). `row_count_before`
        // is the memtable size before any replacement row is appended, so the
        // undo can truncate back to it; `inserted_pks`/`displaced` reverse the
        // insert half, `restored` re-materializes each tombstoned original.
        let mut undo_log = undo_log;
        let outcome = match self.apply_columnar_update_rows(
            task,
            &key,
            &schema,
            &pending,
            system_from,
            undo_log.as_deref_mut(),
        ) {
            Ok(outcome) => outcome,
            Err(e) => return self.response_error(task, e),
        };
        let affected = outcome.affected;

        if let Some(log) = undo_log {
            log.push(UndoEntry::ColumnarUpdate {
                collection_key: key,
                row_count_before,
                inserted_pks: outcome.inserted_pks,
                displaced: outcome.displaced,
                restored: outcome.restored,
            });
        }

        // Note this committed columnar write, exactly as
        // `execute_columnar_insert` does.
        //
        // The columnar checkpoint stamps its generation with the core watermark
        // and that stamp becomes the replay floor, so the watermark must mean
        // "every columnar record at or below this is folded into the engines".
        // An UPDATE that mutated rows without raising it would sit ABOVE the
        // stamp of a checkpoint that already contains it, and replay would
        // re-execute it — appending a duplicate row, since the update is
        // delete-old-PK + insert-new-row rather than an overwrite.
        //
        // Gated on `affected` for the same reason as the insert path: a
        // predicate that matched nothing wrote nothing, so it owes no floor, and
        // re-executing it against the identical restored state matches nothing
        // again.
        if affected > 0 {
            self.invalidate_aggregate_cache_for_collection(
                task.request.database_id.as_u64(),
                task.request.tenant_id.as_u64(),
                collection,
            );
            if let Err(e) = self.note_collection_write(task, collection) {
                return self.response_error(task, e);
            }
            if self.columnar_emits_events(task, collection) {
                self.emit_columnar_update_events(
                    task,
                    collection,
                    &schema,
                    &outcome.pre_images,
                    &outcome.post_images,
                    &outcome.event_surrogates,
                );
            }
        }

        debug!(core = self.core_id, %collection, affected, "columnar update complete");
        self.columnar_dml_response(
            task,
            affected,
            returning,
            rls_filters,
            Some(&schema),
            &outcome.post_images,
        )
    }

    /// Handle columnar DELETE: match the current rows, flushed and in the
    /// memtable, and delete each match.
    /// Returns `{"affected": N}` as JSON payload, or a `RowsPayload` when
    /// `dml.returning` is `Some`.
    ///
    /// A bitemporal collection closes each matched key with a tombstone
    /// version stamped at `system_from` (see `ColumnarDeleteMode::Close`) and
    /// keeps the closed version as history. Any other collection marks each
    /// matched row deleted.
    ///
    /// When `undo_log` is `Some` (the durable COMMIT-replay path inside a
    /// transaction batch), the `(pk_bytes, RowLocation)` of every removed row
    /// is captured into the outcome's undo entry so a sibling sub-plan
    /// failing later in the same COMMIT can restore the rows. On the autocommit
    /// path it is `None`.
    pub(in crate::data::executor) fn execute_columnar_delete(
        &mut self,
        task: &ExecutionTask,
        dml: ColumnarDml<'_>,
        undo_log: Option<&mut Vec<UndoEntry>>,
        limit: Option<usize>,
    ) -> Response {
        let ColumnarDml {
            collection,
            filter_bytes,
            system_from,
            rls_write_check,
            returning,
            rls_filters,
        } = dml;
        debug!(core = self.core_id, %collection, "columnar delete");

        let key = (
            task.request.database_id,
            task.request.tenant_id,
            collection.to_string(),
        );
        let engine = match self.columnar_engines.get(&key) {
            Some(e) => e,
            None => {
                if self.doc_configs.contains_key(&key) {
                    if let Err(e) = decode_scan_filters(filter_bytes, "columnar DELETE filter") {
                        return self.response_error(task, e);
                    }
                    return self.columnar_dml_response(task, 0, returning, rls_filters, None, &[]);
                }
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("columnar engine not found for collection '{collection}'"),
                    },
                );
            }
        };

        let schema = engine.schema().clone();
        let key_columns = match ColumnarKeyColumns::require(&schema, "DELETE") {
            Ok(cols) => cols,
            Err(e) => return self.response_error(task, e),
        };

        // A filter that does not decode refuses the statement. Read as no
        // filter, it would delete every row.
        let filter_predicates = match decode_scan_filters(filter_bytes, "columnar DELETE filter") {
            Ok(filters) => filters,
            Err(e) => return self.response_error(task, e),
        };

        // The image a delete is governed by is the row it removes. Every
        // matched row is decided before the first `engine.delete`, so a
        // rejection removes nothing at all rather than leaving the rows ahead
        // of it already tombstoned. Shared with `execute_columnar_resolve_dml`,
        // which reports this same selection instead of applying it.
        let matched = match self.resolve_columnar_delete_with_images(ResolveDeleteRowsParams {
            key: &key,
            schema: &schema,
            key_columns: &key_columns,
            filter_predicates: &filter_predicates,
            rls_write_check,
            tid: task.request.tenant_id.as_u64(),
            collection,
        }) {
            Ok(mut rows) => {
                if let Some(max) = limit {
                    rows.truncate(max);
                }
                rows
            }
            Err(e) => return self.response_error(task, e),
        };
        let emit_events = self.columnar_emits_events(task, collection);
        let (pk_values, pre_images): (Vec<Value>, Vec<Vec<Value>>) =
            if returning.is_some() || emit_events {
                matched.into_iter().unzip()
            } else {
                (matched.into_iter().map(|(pk, _)| pk).collect(), Vec::new())
            };

        // Undo capture (only on the durable COMMIT-replay path): the location
        // and PK bytes of each removed row, so the undo can cut a close's
        // tombstones or clear a delete's marks, and re-bind the PK index.
        let mut undo_log = undo_log;
        let outcome = match self.apply_columnar_delete_pks(
            &key,
            &schema,
            &pk_values,
            ColumnarDeleteMode::Close { system_from },
            undo_log.as_deref_mut(),
        ) {
            Ok(outcome) => outcome,
            Err(e) => return self.response_error(task, e),
        };
        let affected = outcome.affected;

        if let Some(log) = undo_log {
            log.push(outcome.undo_entry(key));
        }

        // Note this committed columnar write. DELETE
        // replays idempotently, so unlike UPDATE it is not the record whose
        // double-application corrupts — but the watermark is a single claim
        // across all columnar records, and a delete left unstamped understates
        // it, needlessly holding WAL segments and denying a concurrent
        // transaction the conflict it should see against the rows this removed.
        if affected > 0 {
            self.invalidate_aggregate_cache_for_collection(
                task.request.database_id.as_u64(),
                task.request.tenant_id.as_u64(),
                collection,
            );
            if let Err(e) = self.note_collection_write(task, collection) {
                return self.response_error(task, e);
            }
            if emit_events {
                for row in &pre_images {
                    let row_id = crate::data::executor::handlers::columnar_write::columnar_row_id(
                        &schema, row, None,
                    );
                    self.emit_columnar_row_event(
                        task,
                        collection,
                        &schema,
                        crate::event::WriteOp::Delete,
                        row_id,
                        None,
                        Some(row),
                    );
                }
            }
        }

        debug!(core = self.core_id, %collection, affected, "columnar delete complete");
        self.columnar_dml_response(
            task,
            affected,
            returning,
            rls_filters,
            Some(&schema),
            &pre_images,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bridge::envelope::Status;
    use crate::bridge::scan_filter::ScanFilter;
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
    use crate::data::executor::handlers::columnar_write::ColumnarInsertParams;
    use crate::data::executor::response_codec::RowsPayload;
    use crate::engine::document::store::CollectionConfig;
    use nodedb_physical::physical_plan::{
        ColumnarInsertIntent, ReturningColumns, ReturningItem, ReturningSpec,
    };
    use nodedb_query::scan_filter::FilterOp;
    use nodedb_types::RlsWriteCheck;
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};

    const COLLECTION: &str = "items_m";

    fn seed(core: &mut CoreLoop, task: &ExecutionTask, vals: &[(i64, i64)]) {
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("v", ColumnType::Int64),
        ])
        .expect("schema");
        let schema_bytes = zerompk::to_msgpack_vec(&schema).expect("schema bytes");
        let rows: Vec<Value> = vals
            .iter()
            .map(|(id, v)| {
                Value::Object(std::collections::HashMap::from([
                    ("id".to_string(), Value::Integer(*id)),
                    ("v".to_string(), Value::Integer(*v)),
                ]))
            })
            .collect();
        let payload = nodedb_types::value_to_msgpack(&Value::Array(rows)).expect("payload");
        let resp = core.execute_columnar_insert(
            task,
            ColumnarInsertParams {
                collection: COLLECTION,
                payload: &payload,
                format: "msgpack",
                intent: ColumnarInsertIntent::Insert,
                on_conflict_updates: &[],
                surrogates: &[],
                schema_bytes: &schema_bytes,
                provenance: None,
                system_from: None,
                restored_versions: &[],
                rls_write_check: &RlsWriteCheck::NoPolicyApplies,
                returning: None,
                rls_filters: &[],
                spatial_undo: None,
            },
        );
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    }

    fn eq_filter(field: &str, value: Value) -> Vec<u8> {
        zerompk::to_msgpack_vec(&vec![ScanFilter {
            field: field.to_string(),
            op: FilterOp::Eq,
            value,
            clauses: Vec::new(),
            expr: None,
        }])
        .expect("encode filter")
    }

    fn ret_star() -> ReturningSpec {
        ReturningSpec {
            columns: ReturningColumns::Star,
            precommit: None,
        }
    }

    fn ret_cols(names: &[&str]) -> ReturningSpec {
        ReturningSpec {
            columns: ReturningColumns::Named(
                names
                    .iter()
                    .map(|name| ReturningItem::Column {
                        name: (*name).to_string(),
                        alias: None,
                    })
                    .collect(),
            ),
            precommit: None,
        }
    }

    #[test]
    fn update_and_delete_returning_emit_post_and_pre_images_and_honor_rls() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let task = make_default_task();
        seed(&mut core, &task, &[(1, 10), (2, 20), (3, 30)]);

        let check = RlsWriteCheck::NoPolicyApplies;
        let ret = ret_star();
        let updates = vec![(
            "v".to_string(),
            UpdateValue::Literal(nodedb_types::value_to_msgpack(&Value::Integer(99)).expect("v")),
        )];
        let upd_filter = eq_filter("id", Value::Integer(1));
        let upd_resp = core.execute_columnar_update(
            &task,
            ColumnarDml {
                collection: COLLECTION,
                filter_bytes: &upd_filter,
                system_from: None,
                rls_write_check: &check,
                returning: Some(&ret),
                rls_filters: &[],
            },
            &updates,
            None,
        );
        assert_eq!(upd_resp.status, Status::Ok, "{:?}", upd_resp.error_code);
        let upd_rows: RowsPayload =
            zerompk::from_msgpack(upd_resp.payload.as_bytes()).expect("rows");
        assert_eq!(upd_rows.columns, vec!["id", "v"]);
        assert_eq!(upd_rows.rows.len(), 1);
        assert_eq!(upd_rows.rows[0][0].0, Value::Integer(1));
        assert_eq!(upd_rows.rows[0][1].0, Value::Integer(99));

        // DELETE matching id=2 and id=3 with RLS read filter showing only id=3.
        let rls = eq_filter("id", Value::Integer(3));
        let del_named = ret_cols(&["id", "v"]);
        let del_resp = core.execute_columnar_delete(
            &task,
            ColumnarDml {
                collection: COLLECTION,
                filter_bytes: &[],
                system_from: None,
                rls_write_check: &check,
                returning: Some(&del_named),
                rls_filters: &rls,
            },
            None,
            None,
        );
        assert_eq!(del_resp.status, Status::Ok, "{:?}", del_resp.error_code);
        let del_rows: RowsPayload =
            zerompk::from_msgpack(del_resp.payload.as_bytes()).expect("rows");
        assert_eq!(del_rows.columns, vec!["id", "v"]);
        assert_eq!(del_rows.rows.len(), 1);
        assert_eq!(del_rows.rows[0][0].0, Value::Integer(3));
        assert_eq!(del_rows.rows[0][1].0, Value::Integer(30));

        // No-match returns empty rows with named columns intact.
        let none_resp = core.execute_columnar_delete(
            &task,
            ColumnarDml {
                collection: COLLECTION,
                filter_bytes: &[],
                system_from: None,
                rls_write_check: &check,
                returning: Some(&del_named),
                rls_filters: &[],
            },
            None,
            None,
        );
        assert_eq!(none_resp.status, Status::Ok, "{:?}", none_resp.error_code);
        let none_rows: RowsPayload =
            zerompk::from_msgpack(none_resp.payload.as_bytes()).expect("rows");
        assert_eq!(none_rows.columns, vec!["id", "v"]);
        assert!(none_rows.rows.is_empty());
    }

    #[test]
    fn registered_empty_collection_returns_zero_rows_without_engine() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let task = make_default_task();
        let key = (
            task.request.database_id,
            task.request.tenant_id,
            "empty_col".to_string(),
        );
        core.doc_configs
            .insert(key, CollectionConfig::new("empty_col"));

        let check = RlsWriteCheck::NoPolicyApplies;
        let ret = ret_cols(&["id"]);
        let resp = core.execute_columnar_update(
            &task,
            ColumnarDml {
                collection: "empty_col",
                filter_bytes: &[],
                system_from: None,
                rls_write_check: &check,
                returning: Some(&ret),
                rls_filters: &[],
            },
            &[],
            None,
        );
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        let rows: RowsPayload = zerompk::from_msgpack(resp.payload.as_bytes()).expect("rows");
        assert_eq!(rows.columns, vec!["id"]);
        assert!(rows.rows.is_empty());
    }

    fn query_count_and_sum(core: &mut CoreLoop, task: &ExecutionTask) -> (i64, Option<i64>) {
        use crate::data::executor::handlers::aggregate::exec::AggregateExecInputs;
        use crate::data::executor::response_codec::{RowContext, decode_row_payload_value};
        use nodedb_physical::physical_plan::AggregateSpec;

        let aggs = vec![
            AggregateSpec {
                function: "count".to_string(),
                alias: "cnt".to_string(),
                user_alias: Some("cnt".to_string()),
                field: "*".to_string(),
                expr: None,
                param: None,
            },
            AggregateSpec {
                function: "sum".to_string(),
                alias: "total".to_string(),
                user_alias: Some("total".to_string()),
                field: "v".to_string(),
                expr: None,
                param: None,
            },
        ];
        let resp = core.execute_aggregate(AggregateExecInputs {
            task,
            tid: task.request.tenant_id.as_u64(),
            collection: COLLECTION,
            input: None,
            system_time: nodedb_types::SystemTimeScope::Current,
            group_by: &[],
            aggregates: &aggs,
            filters: &[],
            rls_filters: &[],
            having: &[],
            limit: usize::MAX,
            sub_group_by: &[],
            sub_aggregates: &[],
            grouping_sets: &[],
            sort_keys: &[],
        });
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        let decoded =
            decode_row_payload_value(resp.payload.as_bytes(), RowContext::Flat).expect("decode");
        let Value::Array(rows) = decoded else {
            panic!("expected array payload, got {decoded:?}");
        };
        let Value::Object(map) = &rows[0] else {
            panic!("expected row object, got {:?}", rows[0]);
        };
        let cnt = match map.get("cnt") {
            Some(Value::Integer(n)) => *n,
            other => panic!("unexpected cnt: {other:?}"),
        };
        let total = match map.get("total") {
            Some(Value::Integer(n)) => Some(*n),
            Some(Value::Null) => None,
            other => panic!("unexpected total: {other:?}"),
        };
        (cnt, total)
    }

    #[test]
    fn update_and_delete_invalidate_aggregate_cache() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let task = make_default_task();
        seed(&mut core, &task, &[(1, 10), (2, 20), (3, 30)]);

        assert_eq!(query_count_and_sum(&mut core, &task), (3, Some(60)));
        assert_eq!(core.aggregate_cache.len(), 1);

        let check = RlsWriteCheck::NoPolicyApplies;
        let updates = vec![(
            "v".to_string(),
            UpdateValue::Literal(nodedb_types::value_to_msgpack(&Value::Integer(100)).expect("v")),
        )];

        // Unmatched filter (affected == 0) keeps cached result intact.
        let miss_filter = eq_filter("id", Value::Integer(999));
        let miss_upd = core.execute_columnar_update(
            &task,
            ColumnarDml {
                collection: COLLECTION,
                filter_bytes: &miss_filter,
                system_from: None,
                rls_write_check: &check,
                returning: None,
                rls_filters: &[],
            },
            &updates,
            None,
        );
        assert_eq!(miss_upd.status, Status::Ok, "{:?}", miss_upd.error_code);
        assert_eq!(core.aggregate_cache.len(), 1);

        let hit_filter = eq_filter("id", Value::Integer(1));
        let hit_upd = core.execute_columnar_update(
            &task,
            ColumnarDml {
                collection: COLLECTION,
                filter_bytes: &hit_filter,
                system_from: None,
                rls_write_check: &check,
                returning: None,
                rls_filters: &[],
            },
            &updates,
            None,
        );
        assert_eq!(hit_upd.status, Status::Ok, "{:?}", hit_upd.error_code);
        assert!(core.aggregate_cache.is_empty());
        assert_eq!(query_count_and_sum(&mut core, &task), (3, Some(150)));
        assert_eq!(core.aggregate_cache.len(), 1);

        let del_filter = eq_filter("id", Value::Integer(2));
        let hit_del = core.execute_columnar_delete(
            &task,
            ColumnarDml {
                collection: COLLECTION,
                filter_bytes: &del_filter,
                system_from: None,
                rls_write_check: &check,
                returning: None,
                rls_filters: &[],
            },
            None,
            None,
        );
        assert_eq!(hit_del.status, Status::Ok, "{:?}", hit_del.error_code);
        assert!(core.aggregate_cache.is_empty());
        assert_eq!(query_count_and_sum(&mut core, &task), (2, Some(130)));
    }
}
