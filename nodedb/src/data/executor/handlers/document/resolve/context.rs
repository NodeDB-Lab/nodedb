// SPDX-License-Identifier: BUSL-1.1

//! Shared state reads and mutation constructors for resolving a governed
//! document write. Every resolver here reads state and computes images; none
//! writes. Each mutation carries a `precondition` (the exact stored bytes
//! read) so the apply can refuse a resolution state has moved past.

use nodedb_physical::physical_plan::{
    DocumentResolveOutcome, DocumentResolvedMutation, ResolvedSumTarget, ReturningSpec,
    StorageMode, ValidTimeBounds,
};
use nodedb_types::columnar::StrictSchema;
use nodedb_types::{DatabaseId, Surrogate};

use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::returning_rows;
use crate::data::executor::task::ExecutionTask;
use crate::engine::document::store::{RowIdentity, StorageKey};

/// What a resolver returns: the decided mutations and the decided reply, or the
/// error the live handler would have returned for the same input.
pub(super) type ResolveResult = Result<DocumentResolveOutcome, ErrorCode>;

/// The per-collection facts every document resolver reads once. Held rather
/// than re-derived per row, or a bulk resolve pays both probes per match.
pub(super) struct DocResolveCtx {
    pub database_id: u64,
    pub tid: u64,
    /// `Some` exactly when the collection stores Binary Tuples.
    pub strict_schema: Option<StrictSchema>,
    pub bitemporal: bool,
    /// The column a row renders its identity under, per
    /// `CoreLoop::identity_column`.
    pub identity_column: String,
}

/// A row's current stored body and (on bitemporal collections) valid interval,
/// read from one snapshot so resolve checks both atomically.
pub(super) struct ResolvedRow {
    pub body: Vec<u8>,
    pub valid_time: Option<ValidTimeBounds>,
}

impl CoreLoop {
    /// Read the per-collection facts a resolve pass needs.
    pub(super) fn doc_resolve_ctx(
        &self,
        task: &ExecutionTask,
        tid: u64,
        collection: &str,
    ) -> DocResolveCtx {
        let database_id = task.request.database_id.as_u64();
        let config_key = (
            task.request.database_id,
            crate::types::TenantId::new(tid),
            collection.to_string(),
        );
        let strict_schema = self
            .doc_configs
            .get(&config_key)
            .and_then(|c| match &c.storage_mode {
                StorageMode::Strict { schema } => Some(schema.clone()),
                StorageMode::Schemaless => None,
            });
        DocResolveCtx {
            database_id,
            tid,
            strict_schema,
            bitemporal: self.is_bitemporal(database_id, tid, collection),
            identity_column: self.identity_column(database_id, tid, collection),
        }
    }

    /// The row's current stored body and (when bitemporal) valid interval as a
    /// resolve error type, or `None` when absent. Both become the mutation's
    /// preconditions.
    pub(super) fn doc_resolve_read(
        &self,
        ctx: &DocResolveCtx,
        collection: &str,
        row_key: &StorageKey,
    ) -> Result<Option<ResolvedRow>, ErrorCode> {
        let Some(version) = self
            .sparse
            .versioned_get_stamped(ctx.database_id, ctx.tid, collection, row_key, None)
            .map_err(ErrorCode::from)?
        else {
            return Ok(None);
        };
        let valid_time = ctx
            .bitemporal
            .then(|| ValidTimeBounds::from((version.valid_from_ms, version.valid_until_ms)));
        Ok(Some(ResolvedRow {
            body: version.body,
            valid_time,
        }))
    }

    /// The row's current valid interval when the collection is bitemporal, or
    /// `None` when absent or not bitemporal.
    pub(super) fn doc_resolve_valid_time(
        &self,
        ctx: &DocResolveCtx,
        collection: &str,
        row_key: &StorageKey,
    ) -> Result<Option<ValidTimeBounds>, ErrorCode> {
        if !ctx.bitemporal {
            return Ok(None);
        }
        self.sparse
            .versioned_current_validity(ctx.database_id, ctx.tid, collection, row_key)
            .map(|bounds| bounds.map(ValidTimeBounds::from))
            .map_err(ErrorCode::from)
    }
}

/// Bundled inputs for [`put_mutation`] — a plain positional list of six exceeds
/// clippy's arity threshold.
pub(super) struct ResolvedPut<'a> {
    pub collection: &'a str,
    pub document_id: &'a str,
    pub surrogate: Surrogate,
    /// Pre-encode MessagePack body — see `DocumentResolvedMutation`.
    pub value: Vec<u8>,
    /// Raw stored bytes read at resolve time, `None` for an absent row.
    pub precondition: Option<Vec<u8>>,
    /// Valid-time interval read at resolve time on a bitemporal collection.
    pub precondition_valid_time: Option<ValidTimeBounds>,
    pub resolved_sum_targets: &'a [ResolvedSumTarget],
    /// The valid interval the stored version takes.
    pub valid_time: ValidTimeBounds,
}

/// Bundled inputs for [`delete_mutation`].
pub(super) struct ResolvedDelete<'a> {
    pub collection: &'a str,
    pub document_id: &'a str,
    pub surrogate: Surrogate,
    /// Raw stored pre-image read at resolve time.
    pub precondition: Option<Vec<u8>>,
    /// Valid-time interval read at resolve time on a bitemporal collection.
    pub precondition_valid_time: Option<ValidTimeBounds>,
    pub resolved_sum_targets: &'a [ResolvedSumTarget],
}

/// One decided row write.
pub(super) fn put_mutation(
    database_id: DatabaseId,
    put: ResolvedPut<'_>,
) -> Result<DocumentResolvedMutation, ErrorCode> {
    let collection =
        nodedb_types::QualifiedCollection::from_stored(database_id, put.collection.to_owned())
            .map_err(|e| ErrorCode::from(crate::Error::from(e)))?;
    Ok(DocumentResolvedMutation::Put {
        collection,
        document_id: put.document_id.to_owned(),
        surrogate: put.surrogate,
        pk_bytes: put.document_id.as_bytes().to_vec(),
        value: put.value,
        precondition: put.precondition,
        precondition_valid_time: put.precondition_valid_time,
        resolved_sum_targets: put.resolved_sum_targets.to_vec(),
        valid_time: put.valid_time,
    })
}

/// One decided row removal.
pub(super) fn delete_mutation(
    database_id: DatabaseId,
    del: ResolvedDelete<'_>,
) -> Result<DocumentResolvedMutation, ErrorCode> {
    let collection =
        nodedb_types::QualifiedCollection::from_stored(database_id, del.collection.to_owned())
            .map_err(|e| ErrorCode::from(crate::Error::from(e)))?;
    Ok(DocumentResolvedMutation::Delete {
        collection,
        document_id: del.document_id.to_owned(),
        surrogate: del.surrogate,
        pk_bytes: del.document_id.as_bytes().to_vec(),
        precondition: del.precondition,
        precondition_valid_time: del.precondition_valid_time,
        resolved_sum_targets: del.resolved_sum_targets.to_vec(),
    })
}

/// The storage key for a row identity — the form every document reader uses.
pub(super) fn row_key_of(surrogate: Surrogate) -> StorageKey {
    StorageKey::for_surrogate(surrogate)
}

/// The `{"affected": N}` reply a write with no `RETURNING` clause returns.
pub(super) fn affected_payload(affected: usize) -> Vec<u8> {
    let mut payload = Vec::with_capacity(16);
    nodedb_query::msgpack_scan::write_map_header(&mut payload, 1);
    nodedb_query::msgpack_scan::write_kv_i64(&mut payload, "affected", affected as i64);
    payload
}

/// The reply a write returns, decided at resolve time — built through the
/// same `RETURNING` projection live handlers use, over the stored image
/// resolve computed.
pub(super) fn resolved_response_payload(
    returning: Option<&ReturningSpec>,
    rls_filters: &[u8],
    ctx: &DocResolveCtx,
    rows: &[(&RowIdentity, &[u8])],
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<Vec<u8>, ErrorCode> {
    match returning {
        Some(spec) => returning_rows::build_stored_rows_payload(
            spec,
            rls_filters,
            ctx.strict_schema.as_ref(),
            &ctx.identity_column,
            rows,
            crs,
        )
        .map_err(|e| ErrorCode::Internal {
            detail: format!("RETURNING encode: {e}"),
        }),
        None => Ok(affected_payload(rows.len())),
    }
}
