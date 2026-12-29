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

        let mut rows: Vec<(String, Vec<u8>)> = Vec::new();
        let mut skipped: usize = 0;
        let mut row_budget = RowBudget::new(budget);
        let overlay_txn = if sys_cutoff.is_none() {
            task.request.txn_id
        } else {
            None
        };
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
                let fetched =
                    self.overlay_or_base_body(
                        overlay_txn,
                        &config_key,
                        &doc_id,
                        || match sys_cutoff {
                            Some(cut) => self.sparse.versioned_get_as_of(
                                database_id,
                                tid,
                                collection,
                                &doc_id,
                                Some(cut),
                                None,
                            ),
                            None => self.current_row_body(database_id, tid, collection, &doc_id),
                        },
                    );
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

    /// Upgrade pre-v2 `INDEXES_VERSIONED` entries on startup in place into the
    /// v2 order-preserving value encoding (`#759`), preserving every entry's
    /// exact `(doc_id, sys_from)` and `TAG_LIVE`/`TAG_TOMBSTONE` byte. Empty
    /// stores stamp `b"2"` immediately.
    pub(in crate::data) fn migrate_secondary_index_format(&mut self) -> crate::Result<()> {
        self.sparse.migrate_indexes_in_place_to_v2()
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
