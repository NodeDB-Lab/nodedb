// SPDX-License-Identifier: BUSL-1.1

//! Bitmap-prefilter sub-plan execution.
//!
//! When `QueryOp::HashJoin` carries a `left_bitmap` or `right_bitmap`
//! sub-plan, or a vector search carries an inline prefilter plan, the
//! executor calls `run_bitmap_subplan` to execute that sub-plan and collect
//! the resulting surrogates into a `SurrogateBitmap`. The bitmap restricts
//! the consumer's candidates: an empty bitmap admits no row. A failing
//! sub-plan is an error, never an empty bitmap.

use nodedb_types::SurrogateBitmap;

use crate::bridge::envelope::{ErrorCode, PhysicalPlan, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use nodedb_physical::physical_plan::DocumentOp;

use super::materialize::collect_surrogates;

/// Execute a bitmap-producer sub-plan and return the resulting
/// `SurrogateBitmap`.
///
/// A sub-plan that fails returns its error. A sub-plan that succeeds with no
/// rows returns an empty bitmap, which admits no row.
pub(crate) fn run_bitmap_subplan(
    core: &mut CoreLoop,
    task: &ExecutionTask,
    sub_plan: &PhysicalPlan,
) -> crate::Result<SurrogateBitmap> {
    if let PhysicalPlan::Document(DocumentOp::IndexLookup {
        collection,
        path,
        value,
        system_time,
    }) = sub_plan
    {
        return core.index_lookup_surrogates(task, collection.as_str(), path, value, system_time);
    }
    let sub_response = core.run_inline_plan(task, sub_plan);
    if sub_response.status == Status::Error {
        let code = sub_response.error_code.map_or_else(
            || ErrorCode::Internal {
                detail: "bitmap sub-plan failed without an error code".into(),
            },
            |code| *code,
        );
        return Err(crate::Error::DataPlane(code));
    }
    if sub_response.payload.is_empty() {
        return Ok(SurrogateBitmap::new());
    }
    let docs = crate::data::executor::response_codec::decode_response_to_docs(&sub_response)
        .ok_or_else(|| {
            crate::Error::DataPlane(ErrorCode::Internal {
                detail: "bitmap sub-plan returned an undecodable row payload".into(),
            })
        })?;
    Ok(collect_surrogates(&docs))
}

/// Build a `DocumentOp::Scan` physical plan with a surrogate prefilter injected.
///
/// Used by the hash-join executor for the probe side when a bitmap sub-plan
/// was provided. The scan skips rows whose surrogate is absent from `bitmap`,
/// pushing the filter into the document engine before any msgpack decode. An
/// empty `bitmap` scans no row.
///
/// The scan carries no row limit. It reads every admitted row under the scan
/// byte budget, and a side past it fails with `ResourcesExhausted`.
pub(crate) fn prefiltered_scan_plan(
    database_id: nodedb_types::DatabaseId,
    collection: &str,
    bitmap: SurrogateBitmap,
) -> crate::Result<PhysicalPlan> {
    let collection =
        nodedb_types::QualifiedCollection::from_stored(database_id, collection.to_string())?;
    Ok(PhysicalPlan::Document(DocumentOp::Scan {
        collection,
        limit: usize::MAX,
        offset: 0,
        sort_keys: Vec::new(),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        distinct: false,
        projection: Vec::new(),
        computed_columns: Vec::new(),
        window_functions: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        prefilter: Some(bitmap),
    }))
}

#[cfg(test)]
#[path = "hashjoin_inline_tests.rs"]
mod tests;
