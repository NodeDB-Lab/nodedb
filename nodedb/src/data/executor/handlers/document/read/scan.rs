// SPDX-License-Identifier: BUSL-1.1

//! Document collection scan handler.

use tracing::{debug, warn};

use super::projection::apply_projection_msgpack;
use super::{DocFetchParams, DocScanMode};
use crate::bridge::envelope::{ErrorCode, Response};
use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::document::sort;
use crate::data::executor::handlers::provider_scan_compute::apply_windows_and_computed;
use crate::data::executor::row_shape::sparse_row_to_native_doc;
use crate::data::executor::sparse_body_format::SparseBodyFormatRef;
use crate::data::executor::task::ExecutionTask;

/// Parameters for [`CoreLoop::execute_document_scan`].
pub(in crate::data::executor) struct DocumentScanParams<'a> {
    pub tid: u64,
    pub collection: &'a str,
    pub limit: usize,
    pub offset: usize,
    pub sort_keys: &'a [nodedb_physical::physical_plan::SortKeySpec],
    pub filters: &'a [u8],
    pub rls_filters: &'a [u8],
    pub distinct: bool,
    pub projection: &'a [String],
    pub computed_columns_bytes: &'a [u8],
    pub window_functions_bytes: &'a [u8],
    pub mode: DocScanMode,
    pub prefilter: Option<&'a nodedb_types::SurrogateBitmap>,
}

impl CoreLoop {
    pub(in crate::data::executor) fn execute_document_scan(
        &mut self,
        task: &ExecutionTask,
        params: DocumentScanParams<'_>,
    ) -> Response {
        let crs = self.crs_context();
        let DocumentScanParams {
            tid,
            collection,
            limit,
            offset,
            sort_keys,
            filters,
            rls_filters,
            distinct,
            projection,
            computed_columns_bytes,
            window_functions_bytes,
            mode,
            prefilter,
        } = params;
        debug!(
            core = self.core_id,
            %collection,
            limit,
            offset,
            sort_fields = sort_keys.len(),
            "document scan"
        );

        let _scan_guard = match self.acquire_scan_guard(task, tid, collection) {
            Ok(g) => g,
            Err(resp) => return resp,
        };

        let window_specs: Vec<crate::bridge::window_func::WindowFuncSpec> =
            if window_functions_bytes.is_empty() {
                Vec::new()
            } else {
                match zerompk::from_msgpack(window_functions_bytes) {
                    Ok(specs) => specs,
                    Err(e) => {
                        return self.response_error(
                            task,
                            ErrorCode::Internal {
                                detail: format!("malformed scan window functions: {e}"),
                            },
                        );
                    }
                }
            };

        let computed_cols: Vec<crate::bridge::expr_eval::ComputedColumn> =
            if computed_columns_bytes.is_empty() {
                Vec::new()
            } else {
                match zerompk::from_msgpack(computed_columns_bytes) {
                    Ok(specs) => specs,
                    Err(e) => {
                        return self.response_error(
                            task,
                            ErrorCode::Internal {
                                detail: format!("malformed scan computed columns: {e}"),
                            },
                        );
                    }
                }
            };

        let rls_predicates: Vec<ScanFilter> = if rls_filters.is_empty() {
            Vec::new()
        } else {
            match zerompk::from_msgpack(rls_filters) {
                Ok(f) => f,
                Err(e) => {
                    warn!(core = self.core_id, error = %e, "failed to parse scan RLS filters");
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("malformed scan RLS filters: {e}"),
                        },
                    );
                }
            }
        };

        let filter_predicates: Vec<ScanFilter> = if filters.is_empty() {
            Vec::new()
        } else {
            match zerompk::from_msgpack(filters) {
                Ok(f) => f,
                Err(e) => {
                    warn!(core = self.core_id, error = %e, "failed to parse scan filters");
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("malformed scan filters: {e}"),
                        },
                    );
                }
            }
        };

        let config_key = (
            task.request.database_id,
            crate::types::TenantId::new(tid),
            collection.to_string(),
        );
        let identity_column =
            self.identity_column(task.request.database_id.as_u64(), tid, collection);
        let strict_schema = self.doc_configs.get(&config_key).and_then(|c| {
            if let nodedb_physical::physical_plan::StorageMode::Strict { ref schema } =
                c.storage_mode
            {
                Some(schema.clone())
            } else {
                None
            }
        });
        // A `DECIMAL` sort key orders by value: its cells are text and wide
        // integers side by side.
        let decimal_keys = sort::decimal_sort_keys(sort_keys, strict_schema.as_ref());

        // Fetch stage: the ONLY part that differs between a current-time read
        // and a bitemporal `AS OF` / all-versions audit read. It returns the
        // raw rows plus the schema the downstream should decode them with
        // (`None` for temporal reads, whose bodies are already normalized to
        // MessagePack with any synthetic `_ts_*` columns injected). Everything
        // below runs identically for every mode, giving `AS OF` reads full
        // ORDER BY / computed-column / window-function / DISTINCT parity.
        let fetched = self.document_scan_fetch(
            task,
            tid,
            DocFetchParams {
                collection,
                mode: &mode,
                limit,
                offset,
                rls_predicates: &rls_predicates,
                filter_predicates: &filter_predicates,
                strict_schema: strict_schema.as_ref(),
                // A sort reorders the rows, DISTINCT removes some, and a
                // window function reads its whole partition. The first
                // `limit` rows the store returns are then not the first
                // `limit` rows of the answer, so the fetch cannot stop there.
                full_fetch: !sort_keys.is_empty() || distinct || !window_specs.is_empty(),
                prefilter,
            },
        );

        match fetched {
            Ok(fetched) => {
                // Safe point: the storage scan stopped where its deadline
                // passed, so these rows are a prefix of the answer. Emitting
                // them would hand the client a truncated result set that looks
                // complete.
                if fetched.deadline_expired {
                    let check = crate::data::executor::deadline::DeadlineCheck::for_task(task);
                    let _ = check.expired_now();
                    return self.response_error(task, check.error_code());
                }
                // The fetch has already folded this transaction's staged
                // writes in, applied the prefilter and the filters, and
                // bounded the rows by `limit + offset` or by the memory budget.
                let filtered = fetched.rows;
                let effective_schema = fetched.effective_schema;
                // The encoding the rows arrive in from the fetch stage. It is
                // NOT the collection's stored encoding: the fetch stage has
                // already normalized a vector-primary collection's tagged
                // sidecars (and every temporal read's bodies) to standard
                // msgpack, and reports a schema only when the bodies it hands
                // back are still Binary Tuples. Re-resolving the collection's
                // stored kind here would decode already-normalized bodies a
                // second time.
                let body_format = SparseBodyFormatRef::from_schema(effective_schema.as_ref());

                if let Some(ref m) = self.metrics {
                    m.record_document_read();
                }

                // Decode source rows under their resolved storage format.
                // Keep native fields through sorting, windows, and projection.
                let normalizes = !sort_keys.is_empty()
                    || !projection.is_empty()
                    || !computed_cols.is_empty()
                    || !window_specs.is_empty()
                    || effective_schema.is_some();
                let filtered: Vec<(String, Vec<u8>)> = if normalizes {
                    match filtered
                        .into_iter()
                        .map(|(key, bytes)| {
                            sparse_row_to_native_doc(&key, &bytes, body_format, &identity_column)
                        })
                        .collect::<crate::Result<Vec<_>>>()
                    {
                        Ok(rows) => rows,
                        Err(error) => return self.response_error(task, error),
                    }
                } else {
                    match filtered
                        .into_iter()
                        .map(|(key, body)| {
                            let mp = crate::data::executor::row_shape::sparse_body_to_msgpack(
                                &body,
                                body_format,
                            )?;
                            Ok((key.to_string(), mp.into_owned()))
                        })
                        .collect::<crate::Result<Vec<_>>>()
                    {
                        Ok(rows) => rows,
                        Err(error) => return self.response_error(task, error),
                    }
                };

                // With window functions the window pass runs first and the
                // sort after it, so ORDER BY can name a window alias, as the
                // provider scan orders it. The windowed rows stay msgpack, so
                // a NaN or ±Infinity window result reaches the client.
                let sorted = if !window_specs.is_empty() {
                    let (ids, bodies): (Vec<String>, Vec<Vec<u8>>) = filtered.into_iter().unzip();
                    let bodies =
                        match apply_windows_and_computed(bodies, window_functions_bytes, &[], &crs)
                        {
                            Ok(bodies) => bodies,
                            Err(e) => return self.response_error(task, e),
                        };
                    let mut windowed: Vec<(String, Vec<u8>)> =
                        ids.into_iter().zip(bodies).collect();
                    if let Err(e) = sort::sort_rows(&mut windowed, sort_keys, &decimal_keys, &crs) {
                        return self.response_error(task, e);
                    }
                    windowed
                } else if sort_keys.is_empty() {
                    filtered
                } else {
                    match self.sort_document_rows(
                        filtered,
                        sort_keys,
                        &decimal_keys,
                        limit.saturating_add(offset),
                    ) {
                        Ok(sorted) => sorted,
                        Err(e) => return self.response_error(task, e),
                    }
                };

                // Safe point: the sort is the one post-fetch stage whose cost
                // grows with the row count, and it has just finished. Nothing
                // has been emitted yet, so stopping here costs the client
                // nothing but the error.
                let sort_deadline = crate::data::executor::deadline::DeadlineCheck::for_task(task);
                if sort_deadline.expired_now() {
                    return self.response_error(task, sort_deadline.error_code());
                }

                let stream_chunk_size = self.query_tuning.stream_chunk_size;

                if effective_schema.is_some() && window_specs.is_empty() {
                    // SQL DISTINCT semantics require deduplication on the
                    // *projected* row, not the raw document bytes — two rows
                    // with the same `category` but different ids/payload are
                    // distinct as documents but the same under
                    // `SELECT DISTINCT category`. Project first, then dedupe.
                    let projected_rows: Vec<_> = match sorted
                        .into_iter()
                        .map(|(doc_id, mp)| {
                            let projected =
                                apply_projection_msgpack(&mp, &computed_cols, projection, &crs)?;
                            Ok((doc_id, projected))
                        })
                        .collect::<crate::Result<Vec<_>>>()
                    {
                        Ok(rows) => rows,
                        Err(e) => return self.response_error(task, e),
                    };
                    let deduped = if distinct {
                        match distinct_rows(projected_rows) {
                            Ok(rows) => rows,
                            Err(e) => return self.response_error(task, e),
                        }
                    } else {
                        projected_rows
                    };
                    let result: Vec<_> = deduped.into_iter().skip(offset).take(limit).collect();
                    return self.send_document_rows_raw(task, &result, stream_chunk_size);
                }

                let needs_transform = !computed_cols.is_empty() || !projection.is_empty();

                if needs_transform {
                    // Project first so DISTINCT acts on the projected
                    // row, not the raw document.
                    let projected_rows: Vec<_> = match sorted
                        .into_iter()
                        .map(|(doc_id, mp)| {
                            let projected =
                                apply_projection_msgpack(&mp, &computed_cols, projection, &crs)?;
                            Ok((doc_id, projected))
                        })
                        .collect::<crate::Result<Vec<_>>>()
                    {
                        Ok(rows) => rows,
                        Err(e) => return self.response_error(task, e),
                    };
                    let deduped = if distinct {
                        match distinct_rows(projected_rows) {
                            Ok(rows) => rows,
                            Err(e) => return self.response_error(task, e),
                        }
                    } else {
                        projected_rows
                    };
                    let result: Vec<_> = deduped.into_iter().skip(offset).take(limit).collect();
                    self.send_document_rows_raw(task, &result, stream_chunk_size)
                } else {
                    // No projection: `SELECT DISTINCT *` dedupes on the whole
                    // row.
                    let deduped = if distinct {
                        match distinct_rows(sorted) {
                            Ok(rows) => rows,
                            Err(e) => return self.response_error(task, e),
                        }
                    } else {
                        sorted
                    };
                    let rows: Vec<_> = deduped.into_iter().skip(offset).take(limit).collect();
                    self.send_document_rows_raw(task, &rows, stream_chunk_size)
                }
            }
            Err(e) => self.response_error(task, e),
        }
    }
}

/// The rows of `rows` whose canonical identity no earlier row has, in
/// order. Identity compares values, not bytes: `5`, `5.0` and a decimal
/// `5.00` are one value, and column order does not count.
fn distinct_rows(rows: Vec<(String, Vec<u8>)>) -> crate::Result<Vec<(String, Vec<u8>)>> {
    let mut seen = std::collections::HashSet::new();
    let mut kept = Vec::with_capacity(rows.len());
    for (key, row) in rows {
        if seen.insert(crate::util::value_identity::named_row_identity(&row)?) {
            kept.push((key, row));
        }
    }
    Ok(kept)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bridge::envelope::Status;
    use crate::data::executor::core_loop::tests::{make_core_with_dir, task_with_vshard};
    use crate::engine::sparse::btree_versioned::VersionedPut;
    use crate::types::VShardId;
    use nodedb_types::{CollectionKey, DatabaseId, StorageKey, Surrogate};

    #[test]
    fn unnormalized_current_schemaless_scan_converts_raw_json_to_msgpack() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        let coll = "raw_json_docs";
        let raw_json = br#"{"name":"alice","age":30}"#;
        core.sparse
            .versioned_put(VersionedPut {
                database_id: 0,
                tenant: 1,
                coll,
                doc_id: &StorageKey::for_surrogate(Surrogate::new(5)),
                sys_from: 10,
                valid_from_ms: i64::MIN,
                valid_until_ms: i64::MAX,
                body: raw_json,
            })
            .expect("put");
        let home = CollectionKey::from_bare(DatabaseId::DEFAULT, coll).vshard();
        let task = task_with_vshard(VShardId::new(home.as_u32()));
        let resp = core.execute_document_scan(
            &task,
            DocumentScanParams {
                tid: 1,
                collection: coll,
                limit: 10,
                offset: 0,
                sort_keys: &[],
                filters: &[],
                rls_filters: &[],
                distinct: false,
                projection: &[],
                computed_columns_bytes: &[],
                window_functions_bytes: &[],
                mode: DocScanMode::Current,
                prefilter: None,
            },
        );
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        let decoded =
            crate::data::executor::response_codec::decode_payload_value(resp.payload.as_ref())
                .expect("valid msgpack response");
        let rows = decoded.as_array().expect("rows array");
        assert_eq!(rows.len(), 1);
        let data = rows[0].get("data").expect("data field");
        assert_eq!(data.get("name").and_then(|v| v.as_str()), Some("alice"));
        assert_eq!(data.get("age").and_then(|v| v.as_i64()), Some(30));
    }
}
