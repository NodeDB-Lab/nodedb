// SPDX-License-Identifier: BUSL-1.1

//! Secondary-index lookup / fetch handlers for the document engine.
//!
//! Both `WHERE indexed_field = value` entry points (the native
//! `IndexLookup` op and the pgwire-rewritten `IndexedFetch` op) resolve
//! doc IDs through the versioned index: a doc matches at a cut when its
//! version visible at the cut holds exactly the value. Bodies come from the
//! versioned document table at the same cut.

use nodedb_types::StorageKey;
use tracing::{debug, warn};

use crate::bridge::envelope::{ErrorCode, Response};
use nodedb_physical::physical_plan::{IndexProbe, SortKeySpec};

use super::index_fetch_narrow::NarrowSort;
use super::sort;
use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::filter_match::rls_then_where_with_resolved_schema;
use crate::data::executor::row_shape::inject_row_identity;
use crate::data::executor::task::ExecutionTask;

/// Parameters for `execute_document_indexed_fetch`.
///
/// `filters` is the compound-predicate residual left over after the planner
/// pulls the indexed equality out of the WHERE clause (e.g. the
/// `other_col > 'y'` half of `indexed_col = 'x' AND other_col > 'y'`) — see
/// `nodedb-sql`'s `try_document_index_lookup`. `rls_filters` carries row-level
/// security and permission-tree predicates evaluated fail-closed before
/// `filters`.
pub(in crate::data::executor) struct IndexedFetchParams<'a> {
    pub tid: u64,
    pub collection: &'a str,
    pub path: &'a str,
    pub value: &'a str,
    /// Further indexed equalities. A row stays only when every index holds
    /// it, so a wide index never costs a body decode per row.
    pub also: &'a [IndexProbe],
    pub filters: &'a [u8],
    pub rls_filters: &'a [u8],
    pub projection: &'a [String],
    pub limit: usize,
    pub offset: usize,
    /// ORDER BY terms over the rows that pass the residual. `offset` and
    /// `limit` count rows after the sort.
    pub sort_keys: &'a [SortKeySpec],
    /// System-time ordinal cut of the read. `None` for the current state.
    pub system_as_of: Option<i64>,
    /// True for a current read and a transaction snapshot read: the
    /// transaction's staged writes merge on top of the versions read.
    pub merge_overlay: bool,
}

impl CoreLoop {
    /// Execute a secondary index lookup: find all doc IDs where `path = value`.
    ///
    /// Returns a JSON array of document IDs as the payload.
    pub(in crate::data::executor) fn execute_document_index_lookup(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        collection: &str,
        path: &str,
        value: &str,
        system_time: &nodedb_types::SystemTimeScope,
    ) -> Response {
        match self.index_lookup_keys(task, tid, collection, path, value, system_time) {
            Ok(doc_ids) => {
                let doc_ids: Vec<String> = doc_ids.iter().map(|k| k.to_string()).collect();
                let payload = serde_json::json!(doc_ids);
                match sonic_rs::to_vec(&payload) {
                    Ok(bytes) => self.response_with_payload(task, bytes),
                    Err(e) => self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("index lookup encode: {e}"),
                        },
                    ),
                }
            }
            Err(e) => self.response_error(task, e),
        }
    }

    /// The rows whose indexed `path` equals `value`, as a surrogate bitmap.
    /// The rows are the ones `execute_document_index_lookup` names, without
    /// the encoded id list between the index and the bitmap.
    pub(in crate::data::executor) fn index_lookup_surrogates(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        path: &str,
        value: &str,
        system_time: &nodedb_types::SystemTimeScope,
    ) -> crate::Result<nodedb_types::SurrogateBitmap> {
        let tid = task.request.tenant_id.as_u64();
        let keys = self.index_lookup_keys(task, tid, collection, path, value, system_time)?;
        let mut bitmap = nodedb_types::SurrogateBitmap::new();
        for key in &keys {
            bitmap.insert(key.surrogate());
        }
        Ok(bitmap)
    }

    /// Doc IDs where `path = value` at the cut of `system_time`. A current
    /// read and a transaction snapshot read merge the rows the transaction
    /// staged. A historical read sees committed rows only. `AllVersions`
    /// has no single cut and is refused.
    fn index_lookup_keys(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        collection: &str,
        path: &str,
        value: &str,
        system_time: &nodedb_types::SystemTimeScope,
    ) -> crate::Result<Vec<StorageKey>> {
        if matches!(system_time, nodedb_types::SystemTimeScope::AllVersions) {
            return Err(crate::Error::DataPlane(ErrorCode::Unsupported {
                detail: "AS OF SYSTEM TIME NULL (all-versions) is not supported on index \
                         lookups; use a table scan"
                    .into(),
            }));
        }
        debug!(
            core = self.core_id,
            %collection,
            %path,
            %value,
            "document index lookup"
        );
        self.require_maintained_index(task.request.database_id.as_u64(), tid, collection, path)?;

        let doc_engine = crate::engine::document::store::DocumentEngine::new(
            &self.sparse,
            task.request.database_id.as_u64(),
            tid,
        );
        let mut doc_ids =
            doc_engine.index_lookup(collection, path, value, system_time.as_of_ordinal())?;
        let overlay_txn = task
            .request
            .txn_id
            .filter(|_| system_time.merges_txn_overlay());
        if let Some(txn_id) = overlay_txn {
            let coll_key = (
                task.request.database_id,
                crate::types::TenantId::new(tid),
                collection.to_string(),
            );
            let (is_array, case_insensitive) = self.index_path_flags(&coll_key, path);
            self.merge_overlay_into_index_lookup(
                super::super::transaction::overlay::IndexOverlayMergeParams {
                    txn_id,
                    coll_key: &coll_key,
                    path,
                    value,
                    is_array,
                    case_insensitive,
                    // `DocumentOp::IndexLookup` carries no residual
                    // filters at all (it returns bare doc IDs, used by
                    // bitmap-producer callers) — the empty slice makes
                    // the merge's residual re-check a no-op.
                    rls: &[],
                    residual: &[],
                    strict_schema: None,
                },
                &mut doc_ids,
                &|body| self.decode_indexed_body(&coll_key, body),
            )?;
        }
        Ok(doc_ids)
    }

    /// Execute a SELECT rewritten as a secondary-index fetch.
    ///
    /// Resolves doc IDs through `DocumentEngine::index_lookup`, fetches each
    /// document's raw msgpack bytes, applies `offset`/`limit`, and emits rows
    /// via `encode_raw_document_rows` — the same wire format as a document
    /// scan — so the pgwire decoder doesn't need a special case.
    ///
    /// Doc IDs come from the versioned index at the read's cut, and bodies
    /// from the version visible at the same cut, so a doc matches exactly
    /// when its visible version holds the value.
    ///
    /// The compound-predicate residual (`filters`) IS applied to each fetched
    /// body — committed or staged — so a row matching the indexed term but
    /// failing the leftover conjuncts is excluded like a base scan would.
    /// Projection is not yet applied here; the planner falls back to a full
    /// scan for cases this handler doesn't cover (window functions).
    ///
    /// With `sort_keys`, every row that passes the residual is gathered and
    /// ordered, and `offset` and `limit` then cut the ordered rows. Each row
    /// carries its identity, as a scan row does, so a key can name it.
    pub(in crate::data::executor) fn execute_document_indexed_fetch(
        &mut self,
        task: &ExecutionTask,
        params: IndexedFetchParams<'_>,
    ) -> Response {
        let IndexedFetchParams {
            tid,
            collection,
            path,
            value,
            also,
            filters,
            rls_filters,
            projection: _projection,
            limit,
            offset,
            sort_keys,
            system_as_of,
            merge_overlay,
        } = params;
        debug!(
            core = self.core_id,
            %collection,
            %path,
            %value,
            limit,
            offset,
            "document indexed fetch"
        );

        let database_id = task.request.database_id.as_u64();
        // A read at a cut answers from the versioned index at that cut: a row
        // matches when its newest entry at or before the cut is live.
        let as_of = system_as_of;
        let mut doc_ids = match self.probe_index_ids(&super::index_probe::IndexProbes {
            database_id,
            tid,
            collection,
            path,
            value,
            also,
            as_of,
        }) {
            Ok(ids) => ids,
            Err(e) => return self.response_error(task, e),
        };

        // Strict collections store Binary Tuple bytes; the response codec
        // expects msgpack maps. Decode-then-encode here so cross-engine
        // result framing (encode_raw_document_rows) sees valid msgpack.
        let config_key = (
            task.request.database_id,
            crate::types::TenantId::new(tid),
            collection.to_string(),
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

        // Read-your-own-writes for the index-lookup path: the index is never
        // staged, only body storage is, so a
        // staged insert/update/delete that changes `path == value` is
        // invisible to `doc_engine.index_lookup` above. Decode each
        // candidate's staged body and re-extract `path` the same way the
        // index write path does, dropping doc IDs the staged write moved
        // off the value and adding doc IDs it moved onto it.
        let coll_key = (
            task.request.database_id,
            crate::types::TenantId::new(tid),
            collection.to_string(),
        );
        // The residual: the WHERE conjuncts left over after the planner pulled
        // out the indexed equality (e.g. the `other_col > 'y'` half of
        // `indexed_col = 'x' AND other_col > 'y'`) — see `nodedb-sql`'s
        // `try_document_index_lookup`. It is applied to EVERY fetched body
        // below — committed or staged — so a row that satisfies the indexed
        // term but not the residual is excluded exactly like a base scan would
        // exclude it. It is also handed to the overlay merge so a staged Put
        // failing the residual is never even added.
        let rls: Vec<ScanFilter> = if rls_filters.is_empty() {
            Vec::new()
        } else {
            match zerompk::from_msgpack(rls_filters) {
                Ok(f) => f,
                Err(e) => {
                    warn!(core = self.core_id, error = %e, "failed to parse indexed-fetch RLS filters");
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("malformed indexed-fetch RLS filters: {e}"),
                        },
                    );
                }
            }
        };
        let residual: Vec<ScanFilter> = if filters.is_empty() {
            Vec::new()
        } else {
            match zerompk::from_msgpack(filters) {
                Ok(f) => f,
                Err(e) => {
                    warn!(core = self.core_id, error = %e, "failed to parse indexed-fetch residual filters");
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("malformed indexed-fetch filters: {e}"),
                        },
                    );
                }
            }
        };
        // A historical read never sees the overlay, as the document scan
        // does. A transaction snapshot read sees it.
        let overlay_txn = if merge_overlay {
            task.request.txn_id
        } else {
            None
        };
        if let Some(txn_id) = overlay_txn {
            let (is_array, case_insensitive) = self.index_path_flags(&config_key, path);
            if let Err(e) = self.merge_overlay_into_index_lookup(
                super::super::transaction::overlay::IndexOverlayMergeParams {
                    txn_id,
                    coll_key: &coll_key,
                    path,
                    value,
                    is_array,
                    case_insensitive,
                    rls: &rls,
                    residual: &residual,
                    strict_schema: strict_schema.as_ref(),
                },
                &mut doc_ids,
                &|body| self.decode_indexed_body(&config_key, body),
            ) {
                return self.response_error(task, e);
            }
        }

        let identity_column = self.identity_column(database_id, tid, collection);
        // `offset` and `limit` count rows that pass the residual, so the
        // residual runs on every candidate before either applies. A no-LIMIT
        // fetch (`limit == usize::MAX`) is bounded by the per-query byte
        // budget below, never by a row cap.
        let sorted = !sort_keys.is_empty();
        let unbounded = limit == usize::MAX || sorted;
        let mut skipped = 0usize;
        let mut total_bytes = 0usize;
        let mut rows: Vec<(String, Vec<u8>)> = Vec::new();
        // A sorted fetch over a strict collection sorts narrow rows and
        // converts only the rows it keeps (see `NarrowSort`).
        let mut narrow = match (&strict_schema, sorted) {
            (Some(schema), true) => Some(NarrowSort::new(schema, collection, sort_keys)),
            _ => None,
        };
        let crs = self.crs_context();
        for doc_id in doc_ids.iter() {
            if !sorted && rows.len() >= limit {
                break;
            }
            // A doc ID the overlay merge added or superseded above has no
            // correct body in base storage — `overlay_or_base_body` prefers
            // the staged `Put` bytes and only falls back to a base fetch of
            // the current version when the overlay has nothing staged for
            // this surrogate.
            // A read at a cut takes each row's version as of the cutoff.
            let fetched =
                self.overlay_or_base_body(overlay_txn, &coll_key, doc_id, || match as_of {
                    Some(cut) => self.sparse.versioned_get_as_of(
                        database_id,
                        tid,
                        collection,
                        doc_id,
                        Some(cut),
                        None,
                    ),
                    None => self.current_row_body(database_id, tid, collection, doc_id),
                });
            match fetched {
                Ok(Some(bytes)) => {
                    // A row matching the indexed term but failing the residual
                    // (the leftover compound-predicate conjuncts) must be
                    // excluded — checked on the raw stored body, exactly as a
                    // base scan applies its filters, for committed and staged
                    // bodies alike.
                    match rls_then_where_with_resolved_schema(
                        strict_schema.as_ref(),
                        &rls,
                        &residual,
                        doc_id,
                        &bytes,
                        &identity_column,
                        &crs,
                    ) {
                        Ok(true) => {}
                        Ok(false) => continue,
                        Err(e) => {
                            return self.response_error(task, ErrorCode::from(e));
                        }
                    }
                    if !sorted && skipped < offset {
                        skipped += 1;
                        continue;
                    }
                    let (payload, retained_bytes) = if let Some(narrow) = narrow.as_mut() {
                        match narrow.narrow_row(doc_id, bytes, &identity_column) {
                            Ok(row) => row,
                            Err(code) => return self.response_error(task, code),
                        }
                    } else if let Some(ref schema) = strict_schema {
                        // A body that does not decode under its schema is an
                        // error, never passed on as if it were msgpack.
                        match super::super::super::strict_format::binary_tuple_to_msgpack(
                            &bytes, schema,
                        ) {
                            Some(mp) => (mp, 0),
                            None => {
                                return self.response_error(
                                    task,
                                    ErrorCode::Internal {
                                        detail: format!(
                                            "indexed fetch on '{collection}': stored body of \
                                             '{doc_id}' does not decode under the strict schema"
                                        ),
                                    },
                                );
                            }
                        }
                    } else {
                        (bytes, 0)
                    };
                    let payload = if sorted && narrow.is_none() {
                        inject_row_identity(&payload, doc_id, &identity_column).into_owned()
                    } else {
                        payload
                    };
                    let doc_id = doc_id.to_string();
                    total_bytes = total_bytes
                        .saturating_add(doc_id.len())
                        .saturating_add(payload.len())
                        .saturating_add(retained_bytes);
                    if unbounded
                        && crate::data::executor::handlers::scan_budget::budget_exceeded(
                            total_bytes,
                            self.effective_scan_budget_bytes(),
                        )
                    {
                        return self.response_error(task, ErrorCode::ResourcesExhausted);
                    }
                    rows.push((doc_id, payload));
                }
                Ok(None) => {
                    // The overlay staged the row's delete, or the row's
                    // version at the cut is gone: no row.
                }
                Err(e) => {
                    return self.response_error(task, ErrorCode::from(e));
                }
            }
        }

        if sorted {
            let decimal_keys = sort::decimal_sort_keys(sort_keys, strict_schema.as_ref());
            let ordered = match self.sort_document_rows(
                rows,
                sort_keys,
                &decimal_keys,
                limit.saturating_add(offset),
            ) {
                Ok(ordered) => ordered,
                Err(e) => return self.response_error(task, ErrorCode::from(e)),
            };
            let kept: Vec<(String, Vec<u8>)> =
                ordered.into_iter().skip(offset).take(limit).collect();
            rows = match narrow {
                Some(narrow) => match narrow.full_rows(kept, &identity_column) {
                    Ok(full) => full,
                    Err(code) => return self.response_error(task, code),
                },
                None => kept,
            };
        }

        match super::super::super::response_codec::encode_raw_document_rows(&rows) {
            Ok(bytes) => self.response_with_payload(task, bytes),
            Err(e) => self.response_error(task, ErrorCode::from(e)),
        }
    }
}
