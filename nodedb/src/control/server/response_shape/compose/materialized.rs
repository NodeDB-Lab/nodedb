// SPDX-License-Identifier: BUSL-1.1

//! Composed, protocol-neutral materialized response shaping.
//!
//! `shape_response_materialized` is the canonical SELECT-read shaping used by
//! every protocol entrypoint. It performs the full per-payload shaping order
//! (`apply_kv_wrap` -> `apply_walk_wrap` -> `translate_search_response` ->
//! decode -> scan-envelope
//! unwrap -> optional SELECT-list projection) as a single call, producing an
//! already-shaped, already-projected [`ShapeOutcome`]. Every SELECT-read
//! producer — pgwire's non-streaming dispatch, native's dispatch loop — calls
//! this directly and hands the resulting `ShapedRows` to its own protocol
//! encoder; each protocol then encodes those rows in its own wire format
//! (pgwire's RowDescription/DataRow, native's MessagePack, http's JSON).
//!
//! Gateway forwarding shapes through this same call with the forwarded task's
//! plan, so a forwarded payload yields the rows a local one does. Producers
//! with no `PhysicalPlan` in scope (ClusterArray, set-op merges, clone merges)
//! call [`shape_payload_no_plan`], which
//! skips the plan-dependent `apply_kv_wrap` / `translate_search_response`
//! transforms those callers never ran. The pure kernel `shape_decoded_rows`
//! is shared with per-batch lazy streaming callers, which have an
//! already-decoded batch and only need the envelope-unwrap + projection logic.

use crate::bridge::envelope::describe_row_context;
use crate::control::sequence::SequenceAccess;
use crate::control::server::response_translate::dispatch::translate_search_response;
use crate::data::executor::response_codec::{
    RowContext, decode_payload_value, decode_row_payload_value,
};
use nodedb_types::NodeDbError;

use super::super::frozen_answer::{framed_reply, shape_frozen_answer};
use super::super::kv::apply_kv_wrap_for_state;
use super::super::redaction::RedactionCtx;
use super::super::request::MaterializedShapeRequest;
use super::super::returning::shape_returning_rows;
use super::super::schema::OutputSchema;
use super::super::types::{PlanKind, ShapedRows};
use super::super::walk::apply_walk_wrap;
use super::array_slice::shape_array_slice;
use super::graph_rag::shape_graph_rag;
use super::kernel::{empty_shaped, shape_decoded_rows, single_result_row};

/// Translator-injected metadata keys for a search plan, empty for all other plans.
fn search_injected_keys(plan: &crate::bridge::envelope::PhysicalPlan) -> &'static [&'static str] {
    use crate::bridge::envelope::PhysicalPlan;
    use nodedb_physical::physical_plan::{QueryOp, TextOp, VectorOp};

    match plan {
        PhysicalPlan::Vector(
            VectorOp::Search { .. }
            | VectorOp::MultiSearch { .. }
            | VectorOp::SparseSearch { .. }
            | VectorOp::MultiVectorScoreSearch { .. },
        ) => &["_surrogate", "distance"],
        PhysicalPlan::Text(TextOp::Search { .. } | TextOp::PhraseSearch { .. }) => {
            &["_surrogate", "score", "fuzzy"]
        }
        PhysicalPlan::Text(TextOp::HybridSearch { .. } | TextOp::HybridSearchTriple { .. }) => {
            &["_surrogate", "rrf_score", "score", "distance", "fuzzy"]
        }
        PhysicalPlan::Query(QueryOp::Exchange(op)) => search_injected_keys(&op.child),
        PhysicalPlan::Query(QueryOp::PostProcess { input, .. }) => search_injected_keys(input),
        _ => &[],
    }
}

/// For star projections over search plans, hide translator-injected keys
/// unless the schema explicitly declares or projects a column with that name.
fn with_search_injected_keys(
    plan: &crate::bridge::envelope::PhysicalPlan,
    projection: Option<&OutputSchema>,
) -> Option<OutputSchema> {
    let schema = projection.filter(|s| s.is_star)?;
    let injected = search_injected_keys(plan);
    if injected.is_empty() {
        return None;
    }
    let mut cloned = schema.clone();
    let mut changed = false;
    for &key in injected {
        let declared = schema
            .columns
            .iter()
            .any(|c| c.display_name == key || c.lookup_key == key);
        if !declared && !cloned.star.computed_keys.iter().any(|k| k == key) {
            cloned.star.computed_keys.push(key.to_string());
            changed = true;
        }
    }
    changed.then_some(cloned)
}

/// Outcome of materialized response shaping.
///
/// Row-producing plan kinds (`SingleDocument`, `MultiRow`, `ReturningRows`,
/// `ArraySlice`) yield `Rows`. Tag/execution kinds (`Execution`,
/// `DmlResult`, `DmlResultByOp`) yield `Passthrough` — a `ShapedRows` cannot
/// represent a bare `CommandComplete` tag or affected-row count, so callers
/// keep their existing tag / `rows_affected` handling for those.
pub enum ShapeOutcome {
    Rows(ShapedRows),
    Passthrough,
}

/// Shape a single Data-Plane payload into protocol-neutral rows, applying
/// the canonical shaping order: KV point-get wrap, walk wrap, search
/// surrogate->PK naming, payload decode, scan-envelope unwrap, and (when
/// `projection` names columns) SELECT-list column selection.
///
/// Async: the search naming step can ask a collection's home leader for
/// keys this node's catalog lacks.
pub async fn shape_response_materialized(
    request: MaterializedShapeRequest<'_>,
) -> Result<ShapeOutcome, NodeDbError> {
    let MaterializedShapeRequest {
        payload,
        found,
        plan,
        plan_kind,
        projection,
        state,
        database_id,
        tenant_id,
        redaction,
        sequences,
    } = request;

    match plan_kind {
        PlanKind::Execution | PlanKind::DmlResult(_) | PlanKind::DmlResultByOp => {
            return Ok(ShapeOutcome::Passthrough);
        }
        PlanKind::ArraySlice
        | PlanKind::GraphRag
        | PlanKind::ReturningRows
        | PlanKind::SingleDocument
        | PlanKind::MultiRow => {}
    }
    if matches!(plan_kind, PlanKind::ReturningRows)
        && let Some(rows) = frozen_rows(
            payload,
            Some(plan),
            projection,
            sequences.map(|s| s as &dyn SequenceAccess),
        )
    {
        return rows.map(ShapeOutcome::Rows);
    }

    // The plan-dependent transforms run before any decode or shape step:
    // KV wrap, then walk wrap, then search naming.
    let wrapped = apply_walk_wrap(
        plan,
        &apply_kv_wrap_for_state(state, tenant_id, plan, payload, found)?,
    )?;
    let translated =
        translate_search_response(&wrapped, plan, state, database_id, tenant_id).await?;
    let adjusted_projection = with_search_injected_keys(plan, projection);
    shape_translated(
        &translated,
        plan_kind,
        describe_row_context(plan),
        adjusted_projection.as_ref().or(projection),
        redaction,
        sequences.map(|s| s as &dyn SequenceAccess),
        &crate::control::crs_context::crs_set_for(state),
    )
}

/// Shape a write's `RETURNING` payload. Synchronous: a `RETURNING` payload
/// holds stored rows, never search hits, so it has no surrogate to name.
/// Any other plan kind is an internal error, since it can carry search hits.
pub fn shape_returning_materialized(
    request: MaterializedShapeRequest<'_>,
) -> Result<ShapedRows, NodeDbError> {
    let MaterializedShapeRequest {
        payload,
        found,
        plan,
        plan_kind,
        projection,
        state,
        tenant_id,
        redaction,
        sequences,
        ..
    } = request;
    if !matches!(plan_kind, PlanKind::ReturningRows) {
        return Err(crate::Error::Internal {
            detail: format!(
                "returning shaping received a {plan_kind:?} payload, which needs search naming"
            ),
        }
        .into());
    }
    if let Some(rows) = frozen_rows(
        payload,
        Some(plan),
        projection,
        sequences.map(|s| s as &dyn SequenceAccess),
    ) {
        return rows;
    }
    let wrapped = apply_walk_wrap(
        plan,
        &apply_kv_wrap_for_state(state, tenant_id, plan, payload, found)?,
    )?;
    shape_returning_rows(
        &wrapped,
        projection,
        redaction,
        sequences.map(|s| s as &dyn SequenceAccess),
        &crate::control::crs_context::crs_set_for(state),
    )
}

/// The rows of `payload` when it is a routed write's frozen answer: its
/// participant froze them, so they answer as they are. `None` for any other
/// payload.
fn frozen_rows(
    payload: &[u8],
    plan: Option<&crate::bridge::envelope::PhysicalPlan>,
    projection: Option<&OutputSchema>,
    sequences: Option<&dyn SequenceAccess>,
) -> Option<Result<ShapedRows, NodeDbError>> {
    framed_reply(payload)
        .map(|reply| shape_frozen_answer(plan, reply, projection, sequences).map_err(Into::into))
}

/// Shape a payload whose plan-dependent transforms already ran.
fn shape_translated(
    translated: &[u8],
    plan_kind: PlanKind,
    context: RowContext,
    projection: Option<&OutputSchema>,
    redaction: Option<RedactionCtx<'_>>,
    sequences: Option<&dyn SequenceAccess>,
    crs_set: &nodedb_crs::CustomCrsSet,
) -> Result<ShapeOutcome, NodeDbError> {
    let shaped = match plan_kind {
        PlanKind::ArraySlice => {
            shape_array_slice(translated, projection, redaction, sequences, crs_set)?
        }
        PlanKind::GraphRag => {
            shape_graph_rag(translated, projection, redaction, sequences, crs_set)?
        }
        // `RETURNING` rows are held to the columns already announced to the
        // client, when any were — see `super::returning`.
        PlanKind::ReturningRows => {
            shape_returning_rows(translated, projection, redaction, sequences, crs_set)?
        }
        PlanKind::SingleDocument | PlanKind::MultiRow => shape_generic_rows(
            translated, context, projection, redaction, sequences, crs_set,
        )?,
        // The callers return early for these; kept exhaustive (no catch-all,
        // no panic) so a future PlanKind desync degrades to passthrough
        // rather than crashing the connection.
        PlanKind::Execution | PlanKind::DmlResult(_) | PlanKind::DmlResultByOp => {
            return Ok(ShapeOutcome::Passthrough);
        }
    };
    Ok(ShapeOutcome::Rows(shaped))
}

/// Shape a Data-Plane payload with no `PhysicalPlan` in scope.
///
/// Producers that never had a plan to KV-wrap or vector-translate
/// (ClusterArray, set-op merges, clone merges) call this
/// instead of [`shape_response_materialized`]: it applies only the decode +
/// scan-envelope unwrap + optional SELECT-list projection steps, skipping the
/// plan-dependent `apply_kv_wrap` / `translate_search_response` transforms those
/// callers never ran.
///
/// `context` is the row shape of the payload's producer, which the caller
/// states: a merged or cluster payload names it from what produced its rows.
///
/// `sequences` resolves the sequence accessors of the projection's
/// Control-Plane computed columns. A caller with no session in scope passes
/// `None`. A column that calls an accessor then fails rather than shipping
/// NULL. A column that calls none evaluates.
pub fn shape_payload_no_plan(
    payload: &[u8],
    plan_kind: PlanKind,
    context: RowContext,
    projection: Option<&OutputSchema>,
    redaction: Option<RedactionCtx<'_>>,
    sequences: Option<&dyn SequenceAccess>,
    crs_set: &nodedb_crs::CustomCrsSet,
) -> Result<ShapeOutcome, NodeDbError> {
    Ok(match plan_kind {
        PlanKind::Execution | PlanKind::DmlResult(_) | PlanKind::DmlResultByOp => {
            ShapeOutcome::Passthrough
        }
        PlanKind::ArraySlice => ShapeOutcome::Rows(shape_array_slice(
            payload, projection, redaction, sequences, crs_set,
        )?),
        PlanKind::GraphRag => ShapeOutcome::Rows(shape_graph_rag(
            payload, projection, redaction, sequences, crs_set,
        )?),
        PlanKind::ReturningRows => {
            ShapeOutcome::Rows(match frozen_rows(payload, None, projection, sequences) {
                Some(rows) => rows?,
                None => shape_returning_rows(payload, projection, redaction, sequences, crs_set)?,
            })
        }
        PlanKind::SingleDocument | PlanKind::MultiRow => ShapeOutcome::Rows(shape_generic_rows(
            payload, context, projection, redaction, sequences, crs_set,
        )?),
    })
}

/// Shape a `SingleDocument` / `MultiRow` response: decode the payload to a
/// typed value, then hand it to the pure [`shape_decoded_rows`] core.
///
/// Rows decode in row context, so a native object row keeps its field types
/// (see [`crate::data::executor::response_codec::decode_row_payload_value`]).
/// A native row that does not decode fails the call. A payload that decodes
/// as neither msgpack nor JSON falls back to a single "result" column holding
/// its lossy UTF-8 text, matching pgwire's single-row fallback.
fn shape_generic_rows(
    payload: &[u8],
    context: RowContext,
    projection: Option<&OutputSchema>,
    redaction: Option<RedactionCtx<'_>>,
    sequences: Option<&dyn SequenceAccess>,
    crs_set: &nodedb_crs::CustomCrsSet,
) -> crate::Result<ShapedRows> {
    if payload.is_empty() {
        return Ok(super::super::frozen_answer::apply_announced_projection(
            empty_shaped(),
            projection,
        ));
    }
    match decode_row_payload_value(payload, context) {
        Ok(value) => shape_decoded_rows(value, context, projection, redaction, sequences, crs_set),
        // Readable msgpack or JSON whose row decode failed holds a corrupt
        // native row: that is an error, never shown as text.
        Err(error) if decode_payload_value(payload).is_ok() => Err(error),
        Err(_) => Ok(single_result_row(
            String::from_utf8_lossy(payload).into_owned(),
        )),
    }
}

#[cfg(test)]
#[path = "materialized_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "materialized_native_tests.rs"]
mod native_tests;
