// SPDX-License-Identifier: BUSL-1.1

//! PointGet: read one document by id, apply RLS filters, return bytes.

use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::scan_normalize::{sparse_body_to_msgpack, sparse_row_to_doc};
use crate::data::executor::task::ExecutionTask;
use nodedb_types::{RowIdentity, Surrogate};

pub(in crate::data::executor) struct PointGetParams<'a> {
    pub tid: u64,
    pub collection: &'a str,
    pub document_id: &'a str,
    /// Catalog-bound identity. Hex-encoded into the substrate row key
    /// at handler entry so storage addressing is independent of the
    /// user-facing PK string. `None` when the key is unbound in this
    /// database: the read matches no row.
    pub surrogate: Option<Surrogate>,
    pub rls_filters: &'a [u8],
    /// System-time ordinal cut (`None` = current).
    pub system_as_of: Option<i64>,
    pub valid_at_ms: Option<i64>,
    /// True for a current read and a transaction snapshot read: the
    /// reading transaction's staged write of the row answers before the
    /// stored versions.
    pub merge_overlay: bool,
    /// When `true`, encode `(sys_from as u64, body)` so the Control Plane can
    /// populate `NativeResponse::version`.
    pub include_version: bool,
}

impl CoreLoop {
    pub(in crate::data::executor) fn execute_point_get(
        &mut self,
        task: &ExecutionTask,
        p: PointGetParams<'_>,
    ) -> Response {
        let PointGetParams {
            tid,
            collection,
            document_id,
            surrogate,
            rls_filters,
            system_as_of,
            valid_at_ms,
            merge_overlay,
            include_version,
        } = p;
        // A key unbound in this database names no row here.
        let Some(surrogate) = surrogate else {
            return self.response_with_payload(task, Vec::new());
        };
        let storage_key = nodedb_types::StorageKey::for_surrogate(surrogate);
        debug!(
            core = self.core_id,
            %collection,
            %document_id,
            ?system_as_of,
            ?valid_at_ms,
            "point get"
        );

        let database_id = task.request.database_id.as_u64();
        // How this collection's sparse rows are encoded, resolved from its
        // registered kind. Three encodings share the sparse store — schemaless
        // document bodies, strict Binary Tuples, and vector-primary `zerompk`
        // TAGGED sidecars — and a tagged map and a plain document map are both
        // valid MessagePack maps with the same header, so no inspection of the
        // bytes can separate them.
        let body_format = self.sparse_body_format(
            task.request.database_id,
            crate::types::TenantId::new(tid),
            collection,
        );

        let is_temporal_read = system_as_of.is_some() || valid_at_ms.is_some();
        // A current read and a transaction snapshot read see the
        // transaction's own staged write of the row first. A staged put whose
        // interval excludes the valid-time instant is walked past to the
        // committed version, as the read does after COMMIT.
        let walks_past_staged = match (merge_overlay, valid_at_ms, task.request.txn_id) {
            (true, Some(at_ms), Some(txn_id)) => match self.txn_overlays.get(&txn_id) {
                Some(overlay) => {
                    let coll_key = (
                        task.request.database_id,
                        crate::types::TenantId::new(tid),
                        collection.to_string(),
                    );
                    match overlay.staged_put_excludes(&coll_key, surrogate.as_u32(), at_ms) {
                        Ok(excludes) => excludes,
                        Err(e) => return self.response_error(task, ErrorCode::from(e)),
                    }
                }
                None => false,
            },
            _ => false,
        };
        let staged = if merge_overlay && !walks_past_staged {
            self.overlay_point_lookup(
                task,
                tid,
                collection,
                &RowIdentity::from_user_key(document_id),
                surrogate,
            )
        } else {
            None
        };
        // A read at a cut uses the cached current version when it is visible
        // at the cut: its `sys_from` sits at or below the cut, and no newer
        // version exists because the cache holds the newest. A valid-time
        // read walks the row's history, which the cache does not hold.
        let cached_at_cut = match (&staged, system_as_of, valid_at_ms) {
            (None, Some(cut), None) => self
                .doc_cache
                .get_at(database_id, tid, collection, &storage_key, Some(cut))
                .map(<[u8]>::to_vec),
            _ => None,
        };

        if include_version && is_temporal_read {
            return self.response_error(
                task,
                ErrorCode::Unsupported {
                    detail: "versioned point get does not support temporal queries".into(),
                },
            );
        }

        // Fetch data from the overlay, the cache, or storage. A temporal read
        // that the cache cannot answer reads the version visible at the cut
        // with one seek.
        let (data, version_sys_from): (Vec<u8>, Option<i64>) = if let Some(staged) = staged {
            match staged {
                Ok(data) => {
                    if include_version {
                        return self.response_error(
                            task,
                            ErrorCode::Unsupported {
                                detail:
                                    "versioned point get cannot observe an uncommitted staged write"
                                        .into(),
                            },
                        );
                    }
                    (data, None)
                }
                Err(response) => return response,
            }
        } else if let Some(data) = cached_at_cut {
            (data, None)
        } else if is_temporal_read {
            match self.sparse.versioned_get_as_of(
                database_id,
                tid,
                collection,
                &storage_key,
                system_as_of,
                valid_at_ms,
            ) {
                Ok(Some(data)) => (data, None),
                Ok(None) => return self.response_with_payload(task, Vec::new()),
                Err(e) => {
                    return self.response_error(task, ErrorCode::from(e));
                }
            }
        } else {
            let cached = self
                .doc_cache
                .get_with_sys_from(database_id, tid, collection, &storage_key)
                .map(|(sys_from, v)| (sys_from, v.to_vec()));
            if let Some((sys_from, data)) = cached {
                (data, Some(sys_from))
            } else {
                match self.sparse.versioned_get_current_with_sys_from(
                    database_id,
                    tid,
                    collection,
                    &storage_key,
                ) {
                    Ok(Some((sys_from, data))) => {
                        self.doc_cache.put(
                            database_id,
                            tid,
                            collection,
                            &storage_key,
                            sys_from,
                            &data,
                        );
                        (data, Some(sys_from))
                    }
                    Ok(None) => return self.response_with_payload(task, Vec::new()),
                    Err(e) => {
                        tracing::warn!(core = self.core_id, error = %e, "sparse get failed");
                        return self.response_error(task, ErrorCode::from(e));
                    }
                }
            }
        };

        // Normalize once, then gate on the normalized image and return that
        // same image. Evaluating RLS against the stored bytes drops a strict
        // or vector-primary row on a format mismatch rather than on policy —
        // the predicate finds no field it recognizes in a Binary Tuple or in a
        // tagged sidecar — and returning the stored bytes hands the client
        // `[4,"alice"]` where it asked for `alice`.
        //
        // The normalizer borrows when the stored body needed no transcode, so
        // the common schemaless read costs nothing here; only a body that was
        // actually rewritten yields an owned buffer, and only then is `data`
        // superseded.
        //
        // RLS reads a second image with the identity under the collection's
        // identity column, the image a scan of the same row returns: a row
        // that lacks the column carries its identity only in the storage key,
        // so a policy naming the column reads it as absent otherwise. A
        // declared-key row gains no `id`. The client still gets the stored
        // body, which never gains a field it did not have.
        let transcoded = {
            let normalized = match sparse_body_to_msgpack(&data, body_format.as_format_ref()) {
                Ok(normalized) => normalized,
                Err(error) => return self.response_error(task, error),
            };
            if !rls_filters.is_empty() {
                let identity_column = self.identity_column(database_id, tid, collection);
                let gated = match sparse_row_to_doc(
                    &storage_key,
                    &data,
                    body_format.as_format_ref(),
                    &identity_column,
                ) {
                    Ok((_, gated)) => gated,
                    Err(error) => return self.response_error(task, error),
                };
                if !super::super::rls_eval::rls_check_msgpack_bytes(
                    rls_filters,
                    &gated,
                    &self.crs_context(),
                ) {
                    return self.response_with_payload(task, Vec::new());
                }
            }
            match normalized {
                std::borrow::Cow::Owned(v) => Some(v),
                std::borrow::Cow::Borrowed(_) => None,
            }
        };

        let body = transcoded.unwrap_or(data);
        // A vector-primary row reads with its vector, as a scan of it does.
        let body = if matches!(
            body_format,
            crate::data::executor::sparse_body_format::SparseBodyFormat::VectorSidecar
        ) && let Some(field) = self.vector_primary_field(database_id, tid, collection)
        {
            let coll_key = (
                task.request.database_id,
                crate::types::TenantId::new(tid),
                collection.to_string(),
            );
            match self
                .current_primary_vector(
                    task.request.txn_id.filter(|_| merge_overlay),
                    &coll_key,
                    &field,
                    surrogate,
                    system_as_of,
                )
                .and_then(|vector| {
                    super::super::vector_row_column::with_vector_column(&body, &field, &vector)
                }) {
                Ok(row) => row,
                Err(e) => return self.response_error(task, e),
            }
        } else {
            body
        };

        if include_version {
            let sys_from = match version_sys_from {
                Some(v) => v,
                None => {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: "versioned point get missing sys_from".into(),
                        },
                    );
                }
            };
            let version = match u64::try_from(sys_from) {
                Ok(v) => v,
                Err(_) => {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("negative sys_from ordinal: {sys_from}"),
                        },
                    );
                }
            };
            return match crate::data::executor::response_codec::encode_versioned_point_get(
                version, &body,
            ) {
                Ok(encoded) => self.response_with_payload(task, encoded),
                Err(e) => self.response_error(task, ErrorCode::from(e)),
            };
        }
        self.response_with_payload(task, body)
    }
}
