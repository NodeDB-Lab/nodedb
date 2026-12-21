// SPDX-License-Identifier: BUSL-1.1

//! Refusal of an orchestrated write whose source carries a redaction rule.
//!
//! `INSERT ... SELECT`, `MERGE`, and `UPDATE ... FROM` read their source on
//! the Control Plane and write its values into the target. Those rows never
//! pass the result-path masking hook, so a masked column would land in the
//! target unmasked, where the same requester can read it back. The write is
//! refused while any of the requester's roles has a rule on a source
//! collection.

use nodedb_physical::physical_plan::{DocumentOp, RowSource};

use crate::control::gateway::version_set::{provider_names, touched_collections};

use super::lookup::RefusalCtx;

/// The statement and source relation of an orchestrated write, or `None` for
/// any other document op.
pub(super) fn orchestrated_source(op: &DocumentOp) -> Option<(&'static str, &RowSource)> {
    match op {
        DocumentOp::InsertSelect { source, .. } => Some(("INSERT ... SELECT", source)),
        DocumentOp::Merge { source, .. } => Some(("MERGE", source)),
        DocumentOp::UpdateFromJoin { source, .. } => Some(("UPDATE ... FROM", source)),
        DocumentOp::ResolveWrite(inner) => orchestrated_source(inner),
        DocumentOp::PointGet { .. }
        | DocumentOp::PointPut { .. }
        | DocumentOp::PointInsert { .. }
        | DocumentOp::PointDelete { .. }
        | DocumentOp::PointUpdate { .. }
        | DocumentOp::Scan { .. }
        | DocumentOp::BatchInsert { .. }
        | DocumentOp::RangeScan { .. }
        | DocumentOp::Register { .. }
        | DocumentOp::RegisterBatch(_)
        | DocumentOp::IndexLookup { .. }
        | DocumentOp::DropIndex { .. }
        | DocumentOp::BackfillIndex { .. }
        | DocumentOp::IndexedFetch { .. }
        | DocumentOp::BulkUpdate { .. }
        | DocumentOp::BulkDelete { .. }
        | DocumentOp::Upsert { .. }
        | DocumentOp::BatchUpsert { .. }
        | DocumentOp::Truncate { .. }
        | DocumentOp::EstimateCount { .. }
        | DocumentOp::MaterializeScan { .. }
        | DocumentOp::ApplyBalanceDelta { .. }
        | DocumentOp::ResolvedWrite { .. } => None,
    }
}

/// Refuse `source` when one of the requester's roles has a redaction rule on
/// a collection it reads.
pub(super) fn refuse_redacted_source(
    ctx: &RefusalCtx<'_>,
    statement: &str,
    source: &RowSource,
) -> crate::Result<()> {
    // A query source reads its collections and its provider relations: a
    // continuous aggregate or a catalog table routes nowhere, so it is no
    // touched collection, yet its rows reach the target all the same.
    let collections = match source {
        RowSource::DocumentPages(page) => vec![page.collection.as_str().to_owned()],
        RowSource::Query(query) => {
            let mut names = touched_collections(&query.plan);
            names.extend(provider_names(&query.plan).into_iter().map(|name| {
                nodedb_types::QualifiedCollection::new(ctx.database_id, &name)
                    .as_str()
                    .to_owned()
            }));
            names
        }
    };
    match collections
        .iter()
        .find(|collection| !collection.is_empty() && ctx.collection_is_redacted(collection))
    {
        Some(collection) => Err(ctx.refusal(format!(
            "redaction policies on '{collection}' are not supported as the source of \
             {statement}: the copied values bypass column redaction"
        ))),
        None => Ok(()),
    }
}

#[cfg(test)]
#[path = "orchestrated_tests.rs"]
mod tests;
