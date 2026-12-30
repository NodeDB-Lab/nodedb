// SPDX-License-Identifier: BUSL-1.1

//! KV Scan handler and filter extraction.

use nodedb_physical::physical_plan::KvOp;
use nodedb_types::SurrogateBitmap;
use tracing::debug;

use super::scan_read::{KeptExtras, KeptRows, KvScanRead};
use crate::bridge::envelope::{ErrorCode, Response};
use crate::bridge::scan_filter::{FilterOp, ScanFilter, decode_scan_filters};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::deadline::DeadlineCheck;
use crate::data::executor::dispatch::bitmap::hashjoin_inline::sub_plan_error;
use crate::data::executor::task::ExecutionTask;

/// Parameters for the KV SCAN handler.
pub(in crate::data::executor) struct KvScanHandlerParams<'a> {
    pub did: u64,
    pub tid: u64,
    pub collection: &'a str,
    pub cursor: &'a [u8],
    pub count: usize,
    pub match_pattern: Option<&'a str>,
    pub filters: &'a [u8],
    pub rls_filters: &'a [u8],
    pub projection: &'a [String],
    pub computed_columns_bytes: &'a [u8],
    pub sort_keys: &'a [nodedb_physical::physical_plan::SortKeySpec],
    pub surrogate_ceiling: Option<u32>,
    /// The system-time cut the base rows are read at.
    pub system_time: nodedb_types::SystemTimeScope,
    /// Answer stamped sync envelopes keyed by each entry's own key.
    pub sync_envelopes: bool,
    /// Wrap the scanned entries with the engine's next-page cursor.
    pub include_cursor: bool,
}

impl CoreLoop {
    pub(in crate::data::executor) fn execute_kv_scan(
        &self,
        task: &ExecutionTask,
        params: KvScanHandlerParams<'_>,
    ) -> Response {
        let crs = self.crs_context();
        let KvScanHandlerParams {
            did,
            tid,
            collection,
            cursor,
            count,
            match_pattern,
            filters,
            rls_filters,
            projection,
            computed_columns_bytes,
            sort_keys,
            surrogate_ceiling,
            system_time,
            sync_envelopes,
            include_cursor,
        } = params;

        debug!(core = self.core_id, %collection, count, "kv scan");

        // An envelope carries the stored row whole, paired with its key in
        // scan order. A projection or computed column reshapes the row. A
        // sort reorders it away from its key.
        if sync_envelopes
            && (!projection.is_empty()
                || !computed_columns_bytes.is_empty()
                || !sort_keys.is_empty())
        {
            return self.response_error(
                task,
                ErrorCode::Unsupported {
                    detail: format!(
                        "kv scan of '{collection}': a sync envelope scan carries no projection, \
                         computed column or sort key"
                    ),
                },
            );
        }

        // Scan-quiesce gate: refuse new scans against a draining
        // collection so the purge handler can unlink on-disk files
        // without racing an in-flight reader.
        let _scan_guard = match self.acquire_scan_guard(task, tid, collection) {
            Ok(g) => g,
            Err(resp) => return resp,
        };

        let now_ms = self.kv_read_now_ms();

        // A malformed filter payload is an error. Reading it as "no filter"
        // would return every row of the collection.
        let rls_predicates = match decode_scan_filters(rls_filters, "kv scan RLS filter") {
            Ok(predicates) => predicates,
            Err(e) => return self.response_error(task, e),
        };
        let filter_predicates = match decode_scan_filters(filters, "kv scan filter") {
            Ok(predicates) => predicates,
            Err(e) => return self.response_error(task, e),
        };

        // A current scan and a transaction snapshot scan merge staged writes.
        // A historical or all-versions scan reads stored history only.
        let overlay_txn = task
            .request
            .txn_id
            .filter(|_| system_time.merges_txn_overlay());

        // The engine returns rows in slot order. With no sort, any `count`
        // kept rows are the answer, so the read stops there. The filter, the
        // clone ceiling and the overlay run inside the read, so only rows
        // that survive them count. A sort needs every matching row first.
        let pages = include_cursor && sort_keys.is_empty();
        let keep = if sort_keys.is_empty() {
            count
        } else {
            usize::MAX
        };
        let deadline = DeadlineCheck::for_task(task);
        let kept = match self.kv_scan_read(KvScanRead {
            did,
            tid,
            collection,
            cursor,
            keep,
            now_ms,
            match_pattern,
            rls: &rls_predicates,
            filters: &filter_predicates,
            surrogate_ceiling,
            system_time,
            overlay_txn,
            extras: if sync_envelopes {
                KeptExtras::Keys
            } else {
                KeptExtras::None
            },
            cursor_walk: pages,
            budget_bytes: self.effective_scan_budget_bytes(),
            deadline: &deadline,
        }) {
            Ok(kept) => kept,
            Err(e) => return self.response_error(task, e),
        };
        let KeptRows {
            rows: mut result_entries,
            keys: result_keys,
            surrogates: _,
            next_cursor,
        } = kept;

        if deadline.expired_now() {
            return self.response_error(task, ErrorCode::DeadlineExceeded);
        }

        // An envelope scan carries no sort, so the read kept at most `count`
        // rows, already in their final order.
        if sync_envelopes {
            return self.kv_sync_envelope_response(task, result_keys, result_entries);
        }

        // A sort key reads the stored row. A computed entry can take the name of
        // a stored column, so the sort runs before the entries are written.
        if !sort_keys.is_empty()
            && let Err(e) =
                super::super::sort_utils::sort_msgpack_rows(&mut result_entries, sort_keys, &crs)
        {
            return self.response_error(task, e);
        }

        result_entries = match self.apply_kv_projection_and_computed(
            task,
            result_entries,
            projection,
            computed_columns_bytes,
        ) {
            Ok(rows) => rows,
            Err(resp) => return resp,
        };

        if deadline.expired_now() {
            return self.response_error(task, ErrorCode::DeadlineExceeded);
        }

        // The one row cut, after every stage that picks or orders rows. The
        // cursor of a page names what follows its last row, so a page stays
        // whole.
        if !pages {
            result_entries.truncate(count);
        }

        let payload = if pages {
            encode_cursor_page_payload(&next_cursor, &result_entries)
        } else {
            // Build response as flat msgpack array — same format as document/columnar scan.
            let mut payload =
                Vec::with_capacity(result_entries.iter().map(|e| e.len()).sum::<usize>() + 64);
            nodedb_query::msgpack_scan::write_array_header(&mut payload, result_entries.len());
            for entry in &result_entries {
                payload.extend_from_slice(entry);
            }
            payload
        };
        if let Some(ref m) = self.metrics {
            m.record_kv_scan();
        }
        self.response_with_payload(task, payload)
    }

    /// The stored surrogates of the rows the KV scan `plan` reads, for a
    /// bitmap. `None` when a row's surrogate is unknown, or when the plan
    /// cuts a sorted result: the bitmap would then miss or add rows.
    ///
    /// Each row version names itself with the surrogate it was read with. A
    /// second read by key would miss a row that ended after the scan's cut, a
    /// key that is not UTF-8, and a row the transaction only staged.
    pub(in crate::data::executor) fn kv_scan_surrogates(
        &self,
        task: &ExecutionTask,
        plan: &KvOp,
    ) -> crate::Result<Option<SurrogateBitmap>> {
        let KvOp::Scan {
            collection,
            cursor,
            count,
            filters,
            rls_filters,
            match_pattern,
            sort_keys,
            surrogate_ceiling,
            system_time,
            ..
        } = plan
        else {
            return Ok(None);
        };
        if !sort_keys.is_empty() && *count != usize::MAX {
            return Ok(None);
        }
        let did = task.request.database_id.as_u64();
        let tid = task.request.tenant_id.as_u64();
        let collection = collection.as_str();
        let _scan_guard = self
            .acquire_scan_guard(task, tid, collection)
            .map_err(sub_plan_error)?;
        let rls = decode_scan_filters(rls_filters, "kv scan RLS filter")?;
        let filters = decode_scan_filters(filters, "kv scan filter")?;
        let deadline = DeadlineCheck::for_task(task);
        let kept = self
            .kv_scan_read(KvScanRead {
                did,
                tid,
                collection,
                cursor,
                keep: *count,
                now_ms: self.kv_read_now_ms(),
                match_pattern: match_pattern.as_deref(),
                rls: &rls,
                filters: &filters,
                surrogate_ceiling: *surrogate_ceiling,
                system_time: *system_time,
                overlay_txn: task
                    .request
                    .txn_id
                    .filter(|_| system_time.merges_txn_overlay()),
                extras: KeptExtras::Surrogates,
                cursor_walk: false,
                budget_bytes: self.effective_scan_budget_bytes(),
                deadline: &deadline,
            })
            .map_err(crate::Error::DataPlane)?;
        let mut bitmap = SurrogateBitmap::new();
        for surrogate in kept.surrogates {
            let Some(surrogate) = surrogate else {
                return Ok(None);
            };
            bitmap.insert(surrogate);
        }
        Ok(Some(bitmap))
    }

    /// Answer a sync envelope scan: one stamped envelope per kept entry.
    ///
    /// `id` is the entry's key text, the same lossy text a KV row push
    /// names. A body field named `key` never stands in for it. A KV row keeps
    /// no valid interval, so each envelope names all time.
    fn kv_sync_envelope_response(
        &self,
        task: &ExecutionTask,
        keys: Vec<String>,
        rows: Vec<Vec<u8>>,
    ) -> Response {
        use crate::data::executor::response_codec::{StampedRow, encode_stamped_document_rows};

        let stamped: Vec<StampedRow> = keys
            .into_iter()
            .zip(rows)
            .map(|(id, data)| StampedRow {
                id,
                data,
                valid_from_ms: i64::MIN,
                valid_until_ms: i64::MAX,
                crdt_bytes: Vec::new(),
            })
            .collect();
        if let Some(ref m) = self.metrics {
            m.record_kv_scan();
        }
        self.response_with_payload(task, encode_stamped_document_rows(&stamped))
    }

    /// Apply projection and computed columns to a kv scan's raw msgpack rows.
    ///
    /// Runs before sort so `ORDER BY` can name a computed alias. An empty
    /// projection with non-empty computed columns keeps the full row (kv has
    /// no fixed schema to project against) and appends the computed aliases;
    /// a non-empty projection keeps only the named columns plus the computed
    /// aliases. Returns `Err(Response)` on malformed computed-column bytes
    /// or a per-row evaluation error, ready to return directly to the caller.
    fn apply_kv_projection_and_computed(
        &self,
        task: &ExecutionTask,
        result_entries: Vec<Vec<u8>>,
        projection: &[String],
        computed_columns_bytes: &[u8],
    ) -> Result<Vec<Vec<u8>>, Response> {
        let crs = self.crs_context();
        if projection.is_empty() && computed_columns_bytes.is_empty() {
            return Ok(result_entries);
        }

        let computed_cols: Vec<crate::bridge::expr_eval::ComputedColumn> =
            if computed_columns_bytes.is_empty() {
                Vec::new()
            } else {
                match zerompk::from_msgpack(computed_columns_bytes) {
                    Ok(cols) => cols,
                    Err(e) => {
                        return Err(self.response_error(
                            task,
                            ErrorCode::Internal {
                                detail: format!("kv scan: malformed computed bytes: {e}"),
                            },
                        ));
                    }
                }
            };

        if projection.is_empty() {
            crate::data::executor::handlers::provider_scan_compute::apply_windows_and_computed(
                result_entries,
                &[],
                computed_columns_bytes,
                &crs,
            )
            .map_err(|e| self.response_error(task, e))
        } else {
            let mut projected_entries = Vec::with_capacity(result_entries.len());
            for entry in &result_entries {
                let row = crate::data::executor::handlers::document::read::projection::apply_projection_msgpack(
                    entry,
                    &computed_cols,
                    projection,
                    &crs,
                )
                .map_err(|e| self.response_error(task, e))?;
                projected_entries.push(row);
            }
            Ok(projected_entries)
        }
    }
}

/// The secondary-index probe for a decoded filter set: the field and index
/// key of the first top-level `field = <literal>` conjunct.
///
/// A KV index files each value under its coerced-equality bucket, so the
/// literal's key reaches every row the coerced `=` accepts: `5` reaches a
/// stored `5`, `'5'` and `5.0`, and a timestamp reaches the stored strings
/// naming its instant. The key can also reach rows the `=` refuses, and the
/// post-scan filter drops them. A literal that equals nothing, NULL
/// included, gives no probe.
pub(in crate::data::executor) fn eq_index_probe(filters: &[ScanFilter]) -> Option<(&str, Vec<u8>)> {
    filters.iter().find_map(|f| {
        let plain_eq = matches!(f.op, FilterOp::Eq)
            && !f.field.is_empty()
            && f.clauses.is_empty()
            && f.expr.is_none();
        if !plain_eq {
            return None;
        }
        crate::engine::kv::index::kv_probe_key(&f.value).map(|key| (f.field.as_str(), key))
    })
}

/// Encode the engine's raw cursor bytes as a Redis decimal integer cursor.
fn encode_kv_cursor(cursor: &[u8]) -> String {
    if cursor.len() >= 8 {
        u64::from_be_bytes([
            cursor[0], cursor[1], cursor[2], cursor[3], cursor[4], cursor[5], cursor[6], cursor[7],
        ])
        .to_string()
    } else if cursor.len() >= 4 {
        u32::from_be_bytes([cursor[0], cursor[1], cursor[2], cursor[3]]).to_string()
    } else {
        "0".to_string()
    }
}

/// Encode a cursor-bearing scan response as a msgpack map:
/// `{"cursor": "<decimal>", "entries": [row0, row1, ...]}`.
fn encode_cursor_page_payload(next_cursor: &[u8], entries: &[Vec<u8>]) -> Vec<u8> {
    let cursor_str = encode_kv_cursor(next_cursor);
    let mut payload =
        Vec::with_capacity(entries.iter().map(|e| e.len()).sum::<usize>() + cursor_str.len() + 64);
    payload.push(0x82); // fixmap(2)
    write_msgpack_small_str(&mut payload, "cursor");
    write_msgpack_small_str(&mut payload, &cursor_str);
    write_msgpack_small_str(&mut payload, "entries");
    nodedb_query::msgpack_scan::write_array_header(&mut payload, entries.len());
    for entry in entries {
        payload.extend_from_slice(entry);
    }
    payload
}

fn write_msgpack_small_str(buf: &mut Vec<u8>, s: &str) {
    let bytes = s.as_bytes();
    if bytes.len() <= 31 {
        buf.push(0xA0 | bytes.len() as u8);
    } else if bytes.len() <= u8::MAX as usize {
        buf.push(0xD9);
        buf.push(bytes.len() as u8);
    } else {
        buf.push(0xDA);
        buf.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
    }
    buf.extend_from_slice(bytes);
}

#[cfg(test)]
#[path = "scan_tests.rs"]
mod tests;
