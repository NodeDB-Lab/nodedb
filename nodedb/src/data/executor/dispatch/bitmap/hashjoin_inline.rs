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

use crate::bridge::envelope::{ErrorCode, PhysicalPlan, Response, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_read::ColumnarScanParams;
use crate::data::executor::task::ExecutionTask;
use nodedb_physical::physical_plan::{ColumnarOp, DocumentOp, KvOp};

use super::materialize::collect_surrogates;

/// Execute a bitmap-producer sub-plan and return the resulting
/// `SurrogateBitmap`.
///
/// A sub-plan that fails returns its error. A sub-plan that succeeds with no
/// rows returns an empty bitmap, which admits no row. `None` when the rows of
/// the sub-plan name no surrogate.
///
/// Each engine names its rows its own way:
/// - a document index lookup reads them from the index,
/// - a columnar (plain or spatial) or KV scan takes the surrogate its store
///   records, never the text of an `id` or key column,
/// - a document or array sub-plan answers ids that are storage keys,
/// - any other sub-plan answers user values, which name no surrogate.
pub(crate) fn run_bitmap_subplan(
    core: &mut CoreLoop,
    task: &ExecutionTask,
    sub_plan: &PhysicalPlan,
) -> crate::Result<Option<SurrogateBitmap>> {
    match sub_plan {
        PhysicalPlan::Document(DocumentOp::IndexLookup {
            collection,
            path,
            value,
            system_time,
        }) => {
            return core
                .index_lookup_surrogates(task, collection.as_str(), path, value, system_time)
                .map(Some);
        }
        PhysicalPlan::Columnar(plan @ ColumnarOp::Scan { .. }) => {
            return columnar_scan_surrogates(core, task, plan);
        }
        PhysicalPlan::Kv(plan @ KvOp::Scan { .. }) => {
            return core.kv_scan_surrogates(task, plan);
        }
        _ => {}
    }
    let sub_response = core.run_inline_plan(task, sub_plan);
    if sub_response.status == Status::Error {
        return Err(sub_plan_error(sub_response));
    }
    if sub_response.payload.is_empty() {
        return Ok(Some(SurrogateBitmap::new()));
    }
    let docs = crate::data::executor::response_codec::decode_response_to_docs(&sub_response)
        .ok_or_else(|| {
            crate::Error::DataPlane(ErrorCode::Internal {
                detail: "bitmap sub-plan returned an undecodable row payload".into(),
            })
        })?;
    if docs.is_empty() {
        return Ok(Some(SurrogateBitmap::new()));
    }
    let keyed_by_storage_key =
        matches!(sub_plan, PhysicalPlan::Document(_) | PhysicalPlan::Array(_));
    Ok(keyed_by_storage_key
        .then(|| collect_surrogates(&docs))
        .flatten())
}

/// The error a failed sub-plan response carries.
pub(in crate::data::executor) fn sub_plan_error(response: Response) -> crate::Error {
    let code = response.error_code.map_or_else(
        || ErrorCode::Internal {
            detail: "bitmap sub-plan failed without an error code".into(),
        },
        |code| *code,
    );
    crate::Error::DataPlane(code)
}

/// The stored surrogates of the rows the columnar scan `plan` returns.
/// `None` when a row records none.
fn columnar_scan_surrogates(
    core: &mut CoreLoop,
    task: &ExecutionTask,
    plan: &ColumnarOp,
) -> crate::Result<Option<SurrogateBitmap>> {
    let ColumnarOp::Scan {
        collection,
        projection,
        limit,
        filters,
        rls_filters,
        sort_keys,
        system_time,
        valid_at_ms,
        prefilter,
        computed_columns,
    } = plan
    else {
        return Ok(None);
    };
    let mut surrogates = Vec::new();
    let response = core.execute_columnar_scan_naming(
        task,
        ColumnarScanParams {
            collection: collection.as_str(),
            projection,
            limit: *limit,
            filters,
            rls_filters,
            sort_keys,
            system_time: *system_time,
            valid_at_ms: *valid_at_ms,
            prefilter: prefilter.as_ref(),
            computed_columns,
            txn_id: task.request.txn_id,
        },
        Some(&mut surrogates),
    );
    if response.status == Status::Error {
        return Err(sub_plan_error(response));
    }
    let Some(surrogates) = surrogates.into_iter().collect::<Option<Vec<_>>>() else {
        return Ok(None);
    };
    let mut bitmap = SurrogateBitmap::new();
    for surrogate in surrogates {
        bitmap.insert(surrogate);
    }
    Ok(Some(bitmap))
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
