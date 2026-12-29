// SPDX-License-Identifier: BUSL-1.1

//! Row-fetch stage for the document scan pipeline.
//!
//! This is the ONLY stage that differs between a current-time read and a
//! bitemporal `AS OF SYSTEM TIME` / `AS OF VALID TIME` / all-versions audit
//! read. Every post-fetch transform — sort, window functions, computed
//! columns, projection, `DISTINCT` — is shared downstream in
//! [`super::scan`], so temporal reads gain full parity with current-time reads
//! instead of routing through a stunted handler that dropped ordering,
//! computed columns and window functions.
//!
//! A fetch produces the raw rows plus the schema the downstream should decode
//! them with:
//! - **Current**: bodies in their stored encoding (Binary Tuple for strict,
//!   MessagePack or JSON for schemaless), paired with the collection's real
//!   strict schema; the downstream normalizes as needed.
//! - **AsOf / AllVersions**: bodies already normalized to MessagePack (with the
//!   synthetic `_ts_*` temporal columns injected for the audit case) so
//!   `effective_schema` is `None` and the shared sort/window/computed/projection
//!   pipeline operates on a uniform shape.
//!
//! A vector-primary collection stores `zerompk` TAGGED metadata sidecars. Every
//! mode renders them to their values with the row's vector and evaluates
//! filters on the rendered values, so a cut read returns the same row shape a
//! current read returns.
//!
//! A current or cut read stops at `limit + offset` kept rows when nothing
//! downstream reorders or deduplicates them. Each base row resolves against
//! the transaction overlay inside the read, so the cut counts only rows the
//! transaction sees (see `fetch_read`).

use nodedb_crs::CrsContext;
use nodedb_query::EvalError;
use nodedb_types::StorageKey;
use nodedb_types::columnar::schema::StrictSchema;

use super::audit_body::{inject_temporal_columns, strict_audit_body};
use super::fetch_read::DocScanRead;
use super::fetch_types::FetchedRows;
use super::{DocFetchParams, DocScanMode};
use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::filter_match::{
    HeldEvalError, rls_then_where_with_resolved_schema,
};
use crate::data::executor::handlers::scan_budget;
use crate::data::executor::scan_normalize::sparse_body_to_msgpack;
use crate::data::executor::sparse_body_format::{SparseBodyFormat, SparseBodyFormatRef};
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    /// Fetch the raw rows for a document scan according to `mode`, feeding the
    /// shared downstream shaping pipeline in [`super::scan`].
    ///
    /// A fetch with no row bound whose kept rows pass
    /// `max_scan_result_bytes` is `ResourcesExhausted`.
    pub(in crate::data::executor) fn document_scan_fetch(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        params: DocFetchParams<'_>,
    ) -> crate::Result<FetchedRows> {
        let collection = params.collection;
        let rls_predicates = params.rls_predicates;
        let filter_predicates = params.filter_predicates;
        let strict_schema = params.strict_schema;
        let prefilter = params.prefilter;
        // A `full_fetch` read keeps every matching row. Its rows are
        // reordered or deduplicated downstream, so stopping at `limit` keeps
        // the wrong ones. The memory budget bounds it instead.
        let keep = if params.full_fetch || params.limit == usize::MAX {
            usize::MAX
        } else {
            params.limit.saturating_add(params.offset)
        };
        let budget_bytes = self.effective_scan_budget_bytes();

        // Safe point: the storage scans below consult this once per scanned
        // row. A statement that goes over while the scan runs stops where it
        // stands, and `deadline_expired` tells the caller the rows are a
        // prefix, not an answer.
        let deadline = crate::data::executor::deadline::DeadlineCheck::for_task(task);
        let stop = || deadline.expired();
        let database_id = task.request.database_id.as_u64();
        let identity_column = self.identity_column(database_id, tid, collection);
        let crs = self.crs_context();
        let stored = self.stored_body(database_id, tid, collection, strict_schema);
        // A current read and a transaction snapshot read see the staged
        // writes. A historical read never does.
        let overlay_txn = task
            .request
            .txn_id
            .filter(|_| params.mode.merges_txn_overlay());

        match params.mode {
            DocScanMode::Current => {
                let rows = self.document_scan_read(
                    DocScanRead {
                        database_id,
                        tid,
                        collection,
                        sys_cutoff: None,
                        valid_at_ms: None,
                        keep,
                        rls: rls_predicates,
                        filters: filter_predicates,
                        prefilter,
                        stored,
                        native: false,
                        overlay_txn,
                        budget_bytes,
                    },
                    &stop,
                )?;
                // Sidecar rows leave the read rendered, so the schema the
                // downstream decodes with is the stored document schema alone.
                let effective_schema = match stored {
                    StoredBody::VectorSidecar => None,
                    StoredBody::Document(schema) => schema.cloned(),
                };
                Ok(FetchedRows {
                    rows,
                    effective_schema,
                    deadline_expired: deadline.tripped(),
                })
            }
            DocScanMode::AsOf {
                system_as_of,
                valid_at_ms,
                merge_overlay: _,
            } => {
                // A read at one instant carries no version columns, so a
                // predicate over them would drop every row.
                if references_audit_temporal(rls_predicates, filter_predicates) {
                    return Err(crate::Error::FeatureNotSupported {
                        detail: format!(
                            "a filter of '{collection}' reads _ts_system, _ts_valid_from or \
                             _ts_valid_until at one AS OF SYSTEM TIME. Read the versions with \
                             AS OF SYSTEM TIME NULL"
                        ),
                    });
                }
                // A version's stored body is a Binary Tuple for strict and can
                // be JSON for schemaless. The read normalizes each kept row to
                // standard MessagePack, so the shared downstream pipeline reads
                // one shape, and hands it on with no schema. A sidecar row reads
                // with the vector its node carries at the cut, as a point read
                // at the same cut does.
                let rows = self.document_scan_read(
                    DocScanRead {
                        database_id,
                        tid,
                        collection,
                        sys_cutoff: *system_as_of,
                        valid_at_ms: *valid_at_ms,
                        keep,
                        rls: rls_predicates,
                        filters: filter_predicates,
                        prefilter,
                        stored,
                        native: true,
                        overlay_txn,
                        budget_bytes,
                    },
                    &stop,
                )?;
                Ok(FetchedRows {
                    rows,
                    effective_schema: None,
                    deadline_expired: deadline.tripped(),
                })
            }
            DocScanMode::AllVersions { valid_at_ms } => {
                // Every system-time version of every document, delete versions
                // included. Each version is normalized to MessagePack and gets
                // the synthetic `_ts_*` temporal columns injected BEFORE the
                // shared downstream runs, so a user can `SELECT` / `ORDER BY` /
                // project on them. A delete version repeats the cells of the
                // version it closes, with its own `_ts_system` and an empty
                // valid interval.
                // `versioned_scan_all` takes an infallible predicate, so a
                // division/modulo-by-zero is held and returned once the scan
                // ends, rather than silently folded away. The prefilter runs
                // in the predicate too, so `keep` counts only admitted rows.
                let admitted = |doc_id: &StorageKey| {
                    prefilter.is_none_or(|pf| pf.contains(doc_id.surrogate()))
                };
                let vector_field = match stored {
                    StoredBody::VectorSidecar => {
                        self.vector_primary_field(database_id, tid, collection)
                    }
                    StoredBody::Document(_) => None,
                };
                let filters_read_vector = vector_field.as_deref().is_some_and(|field| {
                    crate::data::executor::handlers::vector_row_column::filters_reference_vector_field(
                        rls_predicates,
                        filter_predicates,
                        field,
                    )
                });
                let defer_rls = references_audit_temporal(rls_predicates, &[]);
                let defer_filters = references_audit_temporal(&[], filter_predicates);
                let defer_predicates = defer_rls || defer_filters;
                let held = HeldEvalError::default();
                let predicate = |doc_id: &StorageKey, body: &[u8]| {
                    if !admitted(doc_id) {
                        return false;
                    }
                    if filters_read_vector {
                        return true;
                    }
                    if !defer_predicates {
                        return held.check(|| {
                            stored.matches_governed(
                                rls_predicates,
                                filter_predicates,
                                doc_id,
                                body,
                                &identity_column,
                                &crs,
                            )
                        });
                    }
                    if !defer_rls && !rls_predicates.is_empty() {
                        return held.check(|| {
                            stored.matches_governed(
                                rls_predicates,
                                &[],
                                doc_id,
                                body,
                                &identity_column,
                                &crs,
                            )
                        });
                    }
                    true
                };
                let scan_limit = if defer_predicates || filters_read_vector {
                    usize::MAX
                } else {
                    keep
                };
                // The scan has no row bound of its own when a predicate waits
                // for the injected columns, so the byte budget bounds it.
                let audit_budget = if scan_limit == usize::MAX {
                    budget_bytes
                } else {
                    0
                };
                let raw = self.sparse.versioned_scan_all_budgeted(
                    crate::engine::sparse::btree_versioned::VersionedScanParams {
                        database_id,
                        tenant: tid,
                        coll: collection,
                        sys_cutoff: None,
                        valid_at_ms: *valid_at_ms,
                        limit: scan_limit,
                    },
                    audit_budget,
                    &predicate,
                    &stop,
                )?;
                let raw = held.finish::<_, crate::Error>(raw)?;
                let mut budget = scan_budget::RowBudget::new(audit_budget);
                let mut rows: Vec<(StorageKey, Vec<u8>)> = Vec::with_capacity(raw.len());
                let post_held = HeldEvalError::default();
                for row in raw {
                    if rows.len() >= keep {
                        break;
                    }
                    // A sidecar version renders to its values and the vector
                    // its version held, while the index keeps that vector.
                    let msgpack_body = match stored {
                        StoredBody::VectorSidecar => {
                            let values = sparse_body_to_msgpack(
                                &row.body,
                                SparseBodyFormatRef::VectorSidecar,
                            )?
                            .into_owned();
                            match self.version_primary_vector(
                                database_id,
                                tid,
                                collection,
                                row.doc_id.surrogate(),
                                row.system_from,
                            ) {
                                Some((field, vector)) => {
                                    crate::data::executor::handlers::vector_row_column::with_vector_column(
                                        &values, &field, &vector,
                                    )?
                                }
                                None => values,
                            }
                        }
                        StoredBody::Document(Some(schema)) => strict_audit_body(&row.body, schema)?,
                        StoredBody::Document(None) => row.body,
                    };
                    // A predicate that waits for the temporal columns reads the
                    // vector below, with them.
                    if filters_read_vector
                        && !defer_predicates
                        && !rls_then_where_with_resolved_schema(
                            None,
                            rls_predicates,
                            filter_predicates,
                            &row.doc_id,
                            &msgpack_body,
                            &identity_column,
                            &crs,
                        )?
                    {
                        continue;
                    }
                    let with_ts = inject_temporal_columns(
                        &msgpack_body,
                        row.system_from,
                        row.valid_from_ms,
                        row.valid_until_ms,
                    )?;
                    if defer_predicates
                        && !post_held.check(|| {
                            StoredBody::Document(None).matches_governed(
                                rls_predicates,
                                filter_predicates,
                                &row.doc_id,
                                &with_ts,
                                &identity_column,
                                &crs,
                            )
                        })
                    {
                        continue;
                    }
                    budget
                        .charge(with_ts.len().saturating_add(scan_budget::KEY_BYTES))
                        .map_err(crate::Error::DataPlane)?;
                    rows.push((row.doc_id, with_ts));
                    if defer_predicates && rows.len() >= keep {
                        break;
                    }
                }
                post_held.finish::<_, crate::Error>(())?;
                // Inside a transaction its staged puts follow as the newest
                // versions, with their staged intervals.
                if let (Some(txn_id), StoredBody::Document(schema)) = (task.request.txn_id, stored)
                {
                    let coll_key = (
                        task.request.database_id,
                        crate::types::TenantId::new(tid),
                        collection.to_string(),
                    );
                    let staged_held = HeldEvalError::default();
                    let matches = |doc_id: &StorageKey, body: &[u8]| {
                        if !admitted(doc_id) {
                            return false;
                        }
                        if !defer_predicates {
                            return staged_held.check(|| {
                                stored.matches_governed(
                                    rls_predicates,
                                    filter_predicates,
                                    doc_id,
                                    body,
                                    &identity_column,
                                    &crs,
                                )
                            });
                        }
                        if !defer_rls && !rls_predicates.is_empty() {
                            return staged_held.check(|| {
                                stored.matches_governed(
                                    rls_predicates,
                                    &[],
                                    doc_id,
                                    body,
                                    &identity_column,
                                    &crs,
                                )
                            });
                        }
                        true
                    };
                    let render = |body: &[u8]| match schema {
                        Some(schema) => strict_audit_body(body, schema),
                        None => Ok(body.to_vec()),
                    };
                    let before_staged = rows.len();
                    self.append_staged_audit_versions(
                        super::audit_staged::StagedAuditRead {
                            txn_id,
                            coll_key: &coll_key,
                            valid_at_ms: *valid_at_ms,
                            matches: &matches,
                            render: &render,
                        },
                        &mut rows,
                    )?;
                    staged_held.finish::<_, crate::Error>(())?;
                    if defer_predicates {
                        let post_staged = HeldEvalError::default();
                        let mut kept_staged = Vec::with_capacity(rows.len() - before_staged);
                        for (doc_id, body) in rows.drain(before_staged..) {
                            if post_staged.check(|| {
                                StoredBody::Document(None).matches_governed(
                                    rls_predicates,
                                    filter_predicates,
                                    &doc_id,
                                    &body,
                                    &identity_column,
                                    &crs,
                                )
                            }) {
                                kept_staged.push((doc_id, body));
                            }
                        }
                        post_staged.finish::<_, crate::Error>(())?;
                        rows.extend(kept_staged);
                        if rows.len() > keep {
                            rows.truncate(keep);
                        }
                    }
                    for (_, body) in &rows[before_staged..] {
                        budget
                            .charge(body.len().saturating_add(scan_budget::KEY_BYTES))
                            .map_err(crate::Error::DataPlane)?;
                    }
                }
                Ok(FetchedRows {
                    rows,
                    effective_schema: None,
                    deadline_expired: deadline.tripped(),
                })
            }
        }
    }

    /// The encoding `collection`'s stored bodies use. It is resolved from the
    /// collection's registered kind, never from the bytes: a tagged sidecar and
    /// a plain document body are both valid MessagePack maps with the same
    /// header, so sniffing mis-reads one of them.
    fn stored_body<'s>(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        strict_schema: Option<&'s StrictSchema>,
    ) -> StoredBody<'s> {
        match self.sparse_body_format(
            crate::types::DatabaseId::new(database_id),
            crate::types::TenantId::new(tid),
            collection,
        ) {
            SparseBodyFormat::VectorSidecar => StoredBody::VectorSidecar,
            SparseBodyFormat::Document | SparseBodyFormat::Strict(_) => {
                StoredBody::Document(strict_schema)
            }
        }
    }
}

/// How the fetch stage reads one stored body.
#[derive(Clone, Copy)]
pub(super) enum StoredBody<'s> {
    /// A vector-primary `zerompk` TAGGED metadata sidecar.
    VectorSidecar,
    /// A document body: a Binary Tuple under the strict schema when one is
    /// set, else schemaless MessagePack or JSON.
    Document(Option<&'s StrictSchema>),
}

impl StoredBody<'_> {
    /// Whether the stored `body` under `key` satisfies `rls` (fail-closed)
    /// and then `filters` (with error propagation). Empty slices match all.
    pub(super) fn matches_governed(
        self,
        rls: &[ScanFilter],
        filters: &[ScanFilter],
        key: &StorageKey,
        body: &[u8],
        identity_column: &str,
        crs: &CrsContext<'_>,
    ) -> Result<bool, EvalError> {
        if rls.is_empty() && filters.is_empty() {
            return Ok(true);
        }
        match self {
            StoredBody::VectorSidecar => {
                // Fail-closed if RLS is active and the sidecar cannot render;
                // without RLS, let shape() report the render error.
                let Ok(rendered) = sparse_body_to_msgpack(body, SparseBodyFormatRef::VectorSidecar)
                else {
                    return Ok(rls.is_empty());
                };
                rls_then_where_with_resolved_schema(
                    None,
                    rls,
                    filters,
                    key,
                    &rendered,
                    identity_column,
                    crs,
                )
            }
            StoredBody::Document(schema) => rls_then_where_with_resolved_schema(
                schema,
                rls,
                filters,
                key,
                body,
                identity_column,
                crs,
            ),
        }
    }
}

/// Whether `rls` or `filters` reads any synthetic audit temporal column
/// (`_ts_system`, `_ts_valid_from`, `_ts_valid_until`) injected after raw
/// storage fetch.
fn references_audit_temporal(rls: &[ScanFilter], filters: &[ScanFilter]) -> bool {
    ScanFilter::referenced_fields(rls)
        .into_iter()
        .chain(ScanFilter::referenced_fields(filters))
        .any(|field| {
            matches!(
                field.as_str(),
                "_ts_system" | "_ts_valid_from" | "_ts_valid_until"
            )
        })
}

#[cfg(test)]
#[path = "fetch_tests.rs"]
mod tests;
