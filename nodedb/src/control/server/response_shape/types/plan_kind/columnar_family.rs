// SPDX-License-Identifier: BUSL-1.1

//! `ColumnarOp`, `TimeseriesOp` and `SpatialOp` classification — the three
//! peer engines on the compressed-column storage core.

use nodedb_physical::physical_plan::{ColumnarOp, SpatialOp, TimeseriesOp};

use super::kind::PlanKind;

pub(super) fn describe_columnar(op: &ColumnarOp) -> PlanKind {
    classify_columnar(op).0
}

pub(super) fn returning_verb_columnar(op: &ColumnarOp) -> Option<&'static str> {
    classify_columnar(op).1
}

fn classify_columnar(op: &ColumnarOp) -> (PlanKind, Option<&'static str>) {
    match op {
        ColumnarOp::Scan { .. } => (PlanKind::MultiRow, None),

        ColumnarOp::Insert {
            returning: Some(_), ..
        } => (PlanKind::ReturningRows, Some("INSERT")),

        // Reports `{"accepted": n}`.
        ColumnarOp::Insert { .. } => (PlanKind::DmlResult("INSERT"), None),

        ColumnarOp::Update {
            returning: Some(_), ..
        } => (PlanKind::ReturningRows, Some("UPDATE")),
        ColumnarOp::Delete {
            returning: Some(_), ..
        } => (PlanKind::ReturningRows, Some("DELETE")),

        // Reports `{"affected": n}`.
        ColumnarOp::Update { .. } => (PlanKind::DmlResult("UPDATE"), None),
        ColumnarOp::Delete { .. } => (PlanKind::DmlResult("DELETE"), None),
        // Reports `{"truncated": n}`.
        ColumnarOp::Truncate { .. } => (PlanKind::DmlResult("TRUNCATE"), None),

        // Never reach this classifier: write-resolve proposes them and returns
        // the response itself, shaped from the intercepted `Update` / `Delete`.
        ColumnarOp::ResolvedUpdate { .. }
        | ColumnarOp::ResolvedDelete { .. }
        // Read-only resolve: payload is the internal row set, never a client row.
        | ColumnarOp::ResolveDml { .. }
        // Clone materializer payload (`[cursor, entries]`), decoded by its caller.
        | ColumnarOp::MaterializeScan { .. } => (PlanKind::Execution, None),
    }
}

pub(super) fn describe_timeseries(op: &TimeseriesOp) -> PlanKind {
    classify_timeseries(op).0
}

pub(super) fn returning_verb_timeseries(op: &TimeseriesOp) -> Option<&'static str> {
    classify_timeseries(op).1
}

fn classify_timeseries(op: &TimeseriesOp) -> (PlanKind, Option<&'static str>) {
    match op {
        TimeseriesOp::Scan { .. } => (PlanKind::MultiRow, None),

        TimeseriesOp::Ingest {
            returning: Some(_), ..
        } => (PlanKind::ReturningRows, Some("INSERT")),

        // Reports `{"accepted": n}`.
        TimeseriesOp::Ingest { .. } => (PlanKind::DmlResult("INSERT"), None),
        // Reports `{"truncated": n}`.
        TimeseriesOp::Truncate { .. } => (PlanKind::DmlResult("TRUNCATE"), None),

        // Read-only resolve: payload is the internal admission verdict, never a client row.
        TimeseriesOp::ResolveIngest(_) => (PlanKind::Execution, None),
        // Internal: the REFRESH handler reads the apply's acknowledgement.
        TimeseriesOp::RefreshAggregate { .. } => (PlanKind::Execution, None),
        // Internal: the SHOW / REWRITE PARTITIONS handler decodes the payload.
        TimeseriesOp::Partitions { .. } => (PlanKind::Execution, None),
        // Internal: the coordinator splits the payload into provider rows.
        TimeseriesOp::ReadAggregate { .. } => (PlanKind::Execution, None),
    }
}

pub(super) fn describe_spatial(op: &SpatialOp) -> PlanKind {
    match op {
        SpatialOp::Scan { .. } => PlanKind::MultiRow,

        // Replication-apply plans (sync inbound, WAL dispatch, Raft apply).
        // A client statement never lowers to them, so they answer no client.
        SpatialOp::Insert { .. } | SpatialOp::Delete { .. } => PlanKind::Execution,
    }
}

#[cfg(test)]
#[path = "columnar_family_tests.rs"]
mod tests;
