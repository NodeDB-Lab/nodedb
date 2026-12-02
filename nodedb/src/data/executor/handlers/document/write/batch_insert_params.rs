// SPDX-License-Identifier: BUSL-1.1

//! The inputs of one document batch insert, and the refusal of a page whose
//! per-row lists do not cover every row.

use tracing::warn;

use crate::bridge::envelope::ErrorCode;
use nodedb_physical::physical_plan::{ResolvedSumTarget, ReturningSpec, ValidTimeBounds};

/// Parameters for `CoreLoop::execute_document_batch_insert`.
pub(in crate::data::executor) struct DocumentBatchInsertParams<'a> {
    pub tid: u64,
    pub collection: &'a str,
    pub documents: &'a [(String, Vec<u8>)],
    pub surrogates: &'a [nodedb_types::Surrogate],
    /// `ON CONFLICT DO NOTHING`: a row whose key is already stored, or named
    /// by an earlier row of the page, is skipped instead of refused.
    pub if_absent: bool,
    /// When `Some`, return one row per inserted document — the STORED
    /// post-image of each, in `documents` order.
    pub returning: Option<&'a ReturningSpec>,
    /// Compiled read policy bounding which of those rows the read shows back.
    pub rls_filters: &'a [u8],
    /// Compiled write policy judged on each exact prepared row.
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    /// Join-key VALUE → target row surrogate for every materialized-sum target
    /// this page credits, with one entry per DISTINCT join value across the
    /// batch. The Control Plane resolves them at plan time.
    pub resolved_sum_targets: &'a [ResolvedSumTarget],
    /// Materialized-sum TARGET collections whose delta the Control Plane
    /// settled at plan time and appended as its own `ApplyBalanceDelta` task,
    /// homed on the target's vShard. This page must not apply them as well.
    pub deferred_sum_targets: &'a [String],
    /// The valid interval of each row, parallel to `documents`.
    pub valid_times: &'a [ValidTimeBounds],
}

/// The refusal of a page that is not insertable as carried, or `None`.
///
/// Every index in the system — FTS, vector, spatial, and the secondary
/// btree — is keyed by a row's global surrogate, so a batch is only
/// insertable when it carries one surrogate per document. Writing rows
/// without one puts documents in the collection that no index returns. A
/// page whose valid intervals do not cover every row is malformed too. One
/// unbound surrogate refuses the whole page. Each refusal comes before any
/// row is written.
pub(super) fn batch_insert_refusal(
    core_id: usize,
    params: &DocumentBatchInsertParams<'_>,
) -> Option<ErrorCode> {
    if params.surrogates.len() != params.documents.len() {
        // Recorded here, at the detection site, and never re-emitted as the
        // rejection propagates: the malformation is upstream (a plan
        // builder, or a replicated write record that lost rows), and the
        // error the caller receives names only the symptom.
        crate::diag::batch_insert_without_surrogates(
            params.collection,
            params.documents.len(),
            params.surrogates.len(),
        );
        warn!(
            core = core_id,
            collection = %params.collection,
            doc_count = params.documents.len(),
            surrogate_count = params.surrogates.len(),
            "document batch insert without a surrogate per row; rejecting the batch"
        );
        return Some(ErrorCode::Internal {
            detail: format!(
                "document batch insert for '{}' carries {} documents but {} \
                 surrogates; every cross-engine index is surrogate-keyed, so these \
                 rows cannot be indexed and are not written",
                params.collection,
                params.documents.len(),
                params.surrogates.len(),
            ),
        });
    }
    if params.valid_times.len() != params.documents.len() {
        return Some(ErrorCode::from(crate::Error::from(
            nodedb_physical::physical_plan::ValidTimeRowMissing {
                index: params.valid_times.len().min(params.documents.len()),
                carried: params.valid_times.len(),
            },
        )));
    }
    params.surrogates.iter().find_map(|surrogate| {
        crate::data::executor::handlers::unbound_surrogate::refuse_unbound(
            "document",
            params.collection,
            *surrogate,
        )
    })
}
