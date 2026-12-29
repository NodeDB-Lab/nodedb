// SPDX-License-Identifier: BUSL-1.1

//! Streaming bounded SQL `RangeScan` execution over the v2 order-preserving
//! versioned secondary index (`#759`).

use std::ops::ControlFlow;

use nodedb_physical::physical_plan::StorageMode;
use nodedb_types::TenantId;
use tracing::warn;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::bridge::scan_filter::decode_scan_filters;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::filter_match::rls_then_where_with_resolved_schema;
use crate::data::executor::handlers::scan_budget::{KEY_BYTES, RowBudget};
use crate::data::executor::response_codec;
use crate::data::executor::strict_format;
use crate::data::executor::task::ExecutionTask;
use crate::engine::sparse::btree_versioned::VersionedIndexBounded;

use super::snapshot::RangeScanArgs;

impl CoreLoop {
    /// Execute a codec-encoded SQL `RangeScan` using the streaming bounded
    /// forward/reverse secondary-index cursor. Stops immediately after
    /// `offset + limit` matching rows without materializing or sorting the
    /// whole range.
    pub(in crate::data::executor) fn execute_range_scan_bounded(
        &self,
        task: &ExecutionTask,
        args: RangeScanArgs<'_>,
    ) -> Response {
        let crs = self.crs_context();
        let RangeScanArgs {
            tid,
            collection,
            field,
            lower,
            upper,
            limit,
            rls_filters,
            lower_inclusive,
            upper_inclusive,
            ascending,
            filters,
            offset,
            sys_cutoff,
            projection,
            ..
        } = args;

        let rls = match decode_scan_filters(rls_filters, "range scan RLS filters") {
            Ok(f) => f,
            Err(e) => return self.response_error(task, ErrorCode::from(e)),
        };
        let residual = match decode_scan_filters(filters, "range scan residual filters") {
            Ok(f) => f,
            Err(e) => return self.response_error(task, ErrorCode::from(e)),
        };
        let lower = match lower.map(std::str::from_utf8).transpose() {
            Ok(s) => s.map(|v| (v, lower_inclusive)),
            Err(e) => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("range scan lower bound is not UTF-8: {e}"),
                    },
                );
            }
        };
        let upper = match upper.map(std::str::from_utf8).transpose() {
            Ok(s) => s.map(|v| (v, upper_inclusive)),
            Err(e) => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("range scan upper bound is not UTF-8: {e}"),
                    },
                );
            }
        };

        let database_id = task.request.database_id.as_u64();
        let config_key = (
            task.request.database_id,
            TenantId::new(tid),
            collection.to_string(),
        );
        let strict_schema = self.doc_configs.get(&config_key).and_then(|c| {
            if let StorageMode::Strict { ref schema } = c.storage_mode {
                Some(schema.clone())
            } else {
                None
            }
        });
        let identity_column = self.identity_column(database_id, tid, collection);
        let budget = self.effective_scan_budget_bytes();
        let deadline = crate::data::executor::deadline::DeadlineCheck::for_task(task);

        // If this transaction has uncommitted overlay writes for this collection,
        // fall back to an overlay-merged scan so inserts, updates moving in/out
        // of range, and deletes are 100% visible (Finding #8).
        if sys_cutoff.is_none()
            && let Some(txn_id) = task.request.txn_id
            && self.doc_overlay_view(txn_id, &config_key, None).is_some()
        {
            return self.execute_range_scan_with_overlay(
                task,
                txn_id,
                &config_key,
                strict_schema.as_ref(),
                &identity_column,
                &rls,
                &residual,
                field,
                lower,
                upper,
                ascending,
                offset,
                limit,
                projection,
                budget,
                &deadline,
            );
        }

        let mut rows: Vec<(String, Vec<u8>)> = Vec::new();
        let mut skipped: usize = 0;
        let mut row_budget = RowBudget::new(budget);
        let mut fatal: Option<ErrorCode> = None;

        let walk = self.sparse.versioned_index_range_bounded(
            VersionedIndexBounded {
                database_id,
                tenant: tid,
                coll: collection,
                field,
                lower,
                upper,
                ascending,
                sys_cutoff,
            },
            |doc_id| {
                if deadline.expired() {
                    return Ok(ControlFlow::Break(()));
                }
                let fetched = match sys_cutoff {
                    Some(cut) => self.sparse.versioned_get_as_of(
                        database_id,
                        tid,
                        collection,
                        &doc_id,
                        Some(cut),
                        None,
                    ),
                    None => self.current_row_body(database_id, tid, collection, &doc_id),
                };
                let bytes = match fetched {
                    Ok(Some(b)) => b,
                    Ok(None) => return Ok(ControlFlow::Continue(())),
                    Err(e) => {
                        fatal = Some(ErrorCode::from(e));
                        return Ok(ControlFlow::Break(()));
                    }
                };
                match rls_then_where_with_resolved_schema(
                    strict_schema.as_ref(),
                    &rls,
                    &residual,
                    &doc_id,
                    &bytes,
                    &identity_column,
                    &crs,
                ) {
                    Ok(true) => {}
                    Ok(false) => return Ok(ControlFlow::Continue(())),
                    Err(e) => {
                        fatal = Some(ErrorCode::from(e));
                        return Ok(ControlFlow::Break(()));
                    }
                }
                if skipped < offset {
                    skipped += 1;
                    return Ok(ControlFlow::Continue(()));
                }
                let mp = match &strict_schema {
                    Some(schema) => match strict_format::binary_tuple_to_msgpack(&bytes, schema) {
                        Some(mp) => mp,
                        None => {
                            fatal = Some(ErrorCode::Internal {
                                detail: format!(
                                    "range scan of '{collection}': row {doc_id} is not a Binary \
                                     Tuple readable under the collection's strict schema"
                                ),
                            });
                            return Ok(ControlFlow::Break(()));
                        }
                    },
                    None => bytes,
                };
                let projected = if projection.is_empty() {
                    mp
                } else {
                    project_msgpack_fields(&mp, projection)
                };
                if let Err(code) = row_budget.charge(projected.len().saturating_add(KEY_BYTES)) {
                    fatal = Some(code);
                    return Ok(ControlFlow::Break(()));
                }
                rows.push((doc_id.to_string(), projected));
                if rows.len() >= limit {
                    return Ok(ControlFlow::Break(()));
                }
                Ok(ControlFlow::Continue(()))
            },
        );

        if let Err(e) = walk {
            warn!(core = self.core_id, error = %e, "bounded range scan failed");
            return self.response_error(task, ErrorCode::from(e));
        }
        if let Some(code) = fatal {
            return self.response_error(task, code);
        }
        if deadline.tripped() {
            return self.response_error(task, ErrorCode::DeadlineExceeded);
        }
        match response_codec::encode_raw_document_rows(&rows) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(task, ErrorCode::from(e)),
        }
    }

    /// Overlay-aware fallback when the active transaction holds uncommitted
    /// writes for `config_key`. Reads `BASE ∪ OVERLAY`, checks the encoded
    /// field bound, applies RLS + residual filters, sorts by `field`, and
    /// applies `offset` + `limit`.
    #[allow(clippy::too_many_arguments)]
    fn execute_range_scan_with_overlay(
        &self,
        task: &ExecutionTask,
        txn_id: crate::types::TxnId,
        config_key: &(crate::types::DatabaseId, TenantId, String),
        strict_schema: Option<&nodedb_types::columnar::StrictSchema>,
        identity_column: &str,
        rls: &[crate::bridge::scan_filter::ScanFilter],
        residual: &[crate::bridge::scan_filter::ScanFilter],
        field: &str,
        lower: Option<(&str, bool)>,
        upper: Option<(&str, bool)>,
        ascending: bool,
        offset: usize,
        limit: usize,
        projection: &[String],
        budget: usize,
        deadline: &crate::data::executor::deadline::DeadlineCheck,
    ) -> Response {
        use crate::data::executor::handlers::transaction::overlay::{DocBaseRow, DocOverlayView};
        use crate::engine::sparse::btree_versioned::VersionedScanParams;

        let crs = self.crs_context();
        let database_id = config_key.0.as_u64();
        let tid = config_key.1.as_u64();
        let collection = config_key.2.as_str();
        let mut view: Option<DocOverlayView<'_>> = self.doc_overlay_view(txn_id, config_key, None);
        let mut matched: Vec<(String, String, Vec<u8>)> = Vec::new();
        let mut row_budget = RowBudget::new(budget);
        let mut fatal: Option<ErrorCode> = None;

        let mut consider =
            |doc_id: &nodedb_types::StorageKey, body: &[u8]| -> crate::Result<bool> {
                let Ok(doc) = crate::data::executor::doc_format::decode_document_or_binary_tuple(
                    body,
                    strict_schema,
                    "overlay range scan",
                ) else {
                    return Ok(true);
                };
                let vals = crate::engine::document::store::extract_index_values(&doc, field, false);
                let Some(encoded_key) = vals.into_iter().find(|v| {
                    let lower_ok = match lower {
                        Some((l, true)) => v.as_str() >= l,
                        Some((l, false)) => v.as_str() > l,
                        None => true,
                    };
                    let upper_ok = match upper {
                        Some((u, true)) => v.as_str() <= u,
                        Some((u, false)) => v.as_str() < u,
                        None => true,
                    };
                    lower_ok && upper_ok
                }) else {
                    return Ok(true);
                };
                match rls_then_where_with_resolved_schema(
                    strict_schema,
                    rls,
                    residual,
                    doc_id,
                    body,
                    identity_column,
                    &crs,
                ) {
                    Ok(true) => {}
                    Ok(false) => return Ok(true),
                    Err(e) => {
                        fatal = Some(ErrorCode::from(e));
                        return Ok(false);
                    }
                }
                let mp = match strict_schema {
                    Some(schema) => match strict_format::binary_tuple_to_msgpack(body, schema) {
                        Some(mp) => mp,
                        None => return Ok(true),
                    },
                    None => body.to_vec(),
                };
                let projected = if projection.is_empty() {
                    mp
                } else {
                    project_msgpack_fields(&mp, projection)
                };
                if let Err(code) = row_budget.charge(projected.len().saturating_add(KEY_BYTES)) {
                    fatal = Some(code);
                    return Ok(false);
                }
                matched.push((encoded_key, doc_id.to_string(), projected));
                Ok(true)
            };

        let visit = self.sparse.versioned_visit_as_of(
            VersionedScanParams {
                database_id,
                tenant: tid,
                coll: collection,
                sys_cutoff: None,
                valid_at_ms: None,
                limit: usize::MAX,
            },
            None,
            &|| deadline.expired(),
            |doc_id, body| {
                let Some(ref mut v) = view else {
                    return consider(doc_id, body);
                };
                match v.resolve_base(doc_id)? {
                    DocBaseRow::Hidden => Ok(true),
                    DocBaseRow::Base => consider(doc_id, body),
                    DocBaseRow::Staged(staged) => consider(doc_id, &staged),
                }
            },
        );
        if let Err(e) = visit {
            return self.response_error(task, ErrorCode::from(e));
        }
        if !deadline.expired()
            && let Some(ref mut v) = view
            && let Err(e) = v.for_each_addition(|key, staged| consider(&key, staged))
        {
            return self.response_error(task, ErrorCode::from(e));
        }
        if let Some(code) = fatal {
            return self.response_error(task, code);
        }
        if deadline.tripped() {
            return self.response_error(task, ErrorCode::DeadlineExceeded);
        }
        if ascending {
            matched.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        } else {
            matched.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
        }
        let rows: Vec<(String, Vec<u8>)> = matched
            .into_iter()
            .skip(offset)
            .take(limit)
            .map(|(_, id, mp)| (id, mp))
            .collect();
        match response_codec::encode_raw_document_rows(&rows) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(task, ErrorCode::from(e)),
        }
    }

    /// Upgrade pre-v2 `INDEXES_VERSIONED` entries on startup in place into the
    /// v2 order-preserving value encoding (`#759`), preserving every entry's
    /// exact `(doc_id, sys_from)` and `TAG_LIVE`/`TAG_TOMBSTONE` byte. Uses
    /// strict column declarations (or stored document field types on
    /// schemaless collections) instead of guessing from string contents.
    pub(in crate::data) fn migrate_secondary_index_format(&mut self) -> crate::Result<()> {
        use crate::engine::sparse::btree_versioned::index_bounded::LegacyIndexScalarKind;
        use nodedb_types::columnar::ColumnType;

        let configs = &self.doc_configs;
        let sparse = &self.sparse;
        self.sparse
            .migrate_indexes_in_place_to_v2(|db, tid, coll, field, doc_id| {
                let key = (
                    crate::types::DatabaseId::new(db),
                    TenantId::new(tid),
                    coll.to_string(),
                );
                let normalized = field
                    .strip_prefix("$.")
                    .or_else(|| field.strip_prefix('$'))
                    .unwrap_or(field);
                let strict_schema = configs.get(&key).and_then(|c| match &c.storage_mode {
                    StorageMode::Strict { schema } => Some(schema),
                    StorageMode::Schemaless => None,
                });
                if let Some(schema) = strict_schema
                    && let Some(col) = schema.columns.iter().find(|c| c.name == normalized)
                {
                    return match col.column_type {
                        ColumnType::Bool => LegacyIndexScalarKind::Bool,
                        ColumnType::Int64 => LegacyIndexScalarKind::Int,
                        ColumnType::Float64 | ColumnType::Decimal(_) => {
                            LegacyIndexScalarKind::Float
                        }
                        _ => LegacyIndexScalarKind::Text,
                    };
                }
                // Schemaless: inspect the stored document's actual JSON value
                // type when available, defaulting to Text.
                if let Ok(Some(body)) = sparse.get(db, tid, coll, &doc_id)
                    && let Ok(doc) =
                        crate::data::executor::doc_format::decode_document_or_binary_tuple(
                            &body,
                            strict_schema,
                            "index migration type check",
                        )
                {
                    let mut cur = &doc;
                    for seg in normalized.split('.') {
                        match cur.get(seg) {
                            Some(next) => cur = next,
                            None => return LegacyIndexScalarKind::Text,
                        }
                    }
                    return match cur {
                        serde_json::Value::Bool(_) => LegacyIndexScalarKind::Bool,
                        serde_json::Value::Number(n) => {
                            if n.is_i64() || n.is_u64() {
                                LegacyIndexScalarKind::Int
                            } else {
                                LegacyIndexScalarKind::Float
                            }
                        }
                        _ => LegacyIndexScalarKind::Text,
                    };
                }
                LegacyIndexScalarKind::Text
            })
    }
}

/// Keep only the requested top-level fields from a MessagePack map row.
/// Falls back to the original bytes if the body is not a MessagePack map.
fn project_msgpack_fields(mp: &[u8], projection: &[String]) -> Vec<u8> {
    let Ok(rmpv::Value::Map(entries)) = rmpv::decode::read_value(&mut std::io::Cursor::new(mp))
    else {
        return mp.to_vec();
    };
    let kept: Vec<(rmpv::Value, rmpv::Value)> = entries
        .into_iter()
        .filter(|(k, _)| {
            k.as_str()
                .is_some_and(|name| projection.iter().any(|p| p == name))
        })
        .collect();
    let mut out = Vec::with_capacity(mp.len());
    if rmpv::encode::write_value(&mut out, &rmpv::Value::Map(kept)).is_ok() {
        out
    } else {
        mp.to_vec()
    }
}
