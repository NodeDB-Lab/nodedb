// SPDX-License-Identifier: BUSL-1.1

//! Columnar implementation of [`EngineWriteResolver`].
//!
//! Resolves a columnar predicate `UPDATE`/`DELETE` to the concrete rows it
//! writes, then rebuilds it as `ColumnarOp::ResolvedUpdate` /
//! `ResolvedDelete`. Two writes resolve: one a write policy governs, and an
//! `UPDATE` that assigns a primary-key column. The surrogate map binds a
//! surrogate to one primary key, so a row that moves to another key takes the
//! surrogate of that key. Only the Control Plane allocates surrogates, so the
//! moved rows are read first and the write carries each new surrogate.

use async_trait::async_trait;
use nodedb_types::{RlsWriteCheck, SystemTimeScope, Value};

use crate::bridge::envelope::{PhysicalPlan, Status};
use crate::control::maintenance::clone_materializer::dispatch_local_traced;
use crate::control::state::SharedState;
use crate::types::TxnId;
use nodedb_physical::physical_plan::{ColumnarOp, ReturningSpec};

use super::moved_rows::{ResolvedUpdateEntry, bind_moved_rows};
use super::resolved_rows::ResolvedRows;
use super::resolver::{EngineWriteResolver, WriteResolveContext};

/// The rows a resolve reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ResolveView {
    /// The committed current rows. The write holds each row's version.
    Committed,
    /// The rows a transaction block sees: the committed rows at the cut, with
    /// the block's staged writes on top. The block's recorded predicate read
    /// holds the rows, so the write names no versions.
    Block {
        txn_id: TxnId,
        system_time: SystemTimeScope,
    },
}

/// A columnar predicate `UPDATE`/`DELETE` that resolves before it is written,
/// extracted at interception.
pub struct ColumnarWriteResolver {
    collection: nodedb_types::QualifiedCollection,
    /// Serialized `Vec<ScanFilter>` — the statement's `WHERE` clause.
    filters: Vec<u8>,
    /// Field assignments for an `UPDATE`. Empty for a `DELETE`.
    updates: Vec<(String, nodedb_physical::physical_plan::UpdateValue)>,
    is_update: bool,
    rls_write_check: RlsWriteCheck,
    returning: Option<ReturningSpec>,
    rls_filters: Vec<u8>,
    view: ResolveView,
}

/// The resolver for `op`, or `None` when it neither carries a live write
/// predicate nor assigns a primary-key column.
pub(super) fn resolver_for_columnar_op(op: &ColumnarOp) -> Option<Box<dyn EngineWriteResolver>> {
    columnar_resolver(op, ResolveView::Committed)
        .map(|resolver| Box::new(resolver) as Box<dyn EngineWriteResolver>)
}

/// Exhaustive over `ColumnarOp` — a new op fails to compile here.
pub(super) fn columnar_resolver(
    op: &ColumnarOp,
    view: ResolveView,
) -> Option<ColumnarWriteResolver> {
    let mut moves_keys = false;
    let (collection, filters, updates, is_update, rls_write_check, returning, rls_filters) =
        match op
    {
        ColumnarOp::Update {
            collection,
            filters,
            updates,
            system_from: _,
            rls_write_check,
            system_time: _,
            returning,
            rls_filters,
            assigns_key,
        } => {
            moves_keys = *assigns_key;
            (
                collection,
                filters,
                Some(updates),
                true,
                rls_write_check,
                returning,
                rls_filters,
            )
        }
        ColumnarOp::Delete {
            collection,
            filters,
            system_from: _,
            rls_write_check,
            system_time: _,
            returning,
            rls_filters,
            limit: _,
        } => (
            collection,
            filters,
            None,
            false,
            rls_write_check,
            returning,
            rls_filters,
        ),
        ColumnarOp::Insert { .. }
        | ColumnarOp::Scan { .. }
        | ColumnarOp::ResolvedUpdate { .. }
        | ColumnarOp::ResolvedDelete { .. }
        | ColumnarOp::ResolveDml { .. }
        | ColumnarOp::MaterializeScan { .. }
        // Refused at injection under a write policy; carries no predicate.
        | ColumnarOp::Truncate { .. } => return None,
    };
    if !moves_keys && !rls_write_check.has_predicate() {
        return None;
    }
    Some(ColumnarWriteResolver {
        collection: collection.clone(),
        filters: filters.clone(),
        updates: updates.cloned().unwrap_or_default(),
        is_update,
        rls_write_check: rls_write_check.clone(),
        returning: returning.clone(),
        rls_filters: rls_filters.clone(),
        view,
    })
}

#[async_trait]
impl EngineWriteResolver for ColumnarWriteResolver {
    fn collection(&self) -> &str {
        self.collection.as_str()
    }

    fn build_resolve_op(&self) -> PhysicalPlan {
        PhysicalPlan::Columnar(ColumnarOp::ResolveDml {
            collection: self.collection.clone(),
            filters: self.filters.clone(),
            updates: self.updates.clone(),
            is_update: self.is_update,
            rls_write_check: self.rls_write_check.clone(),
            system_time: match self.view {
                ResolveView::Committed => SystemTimeScope::Current,
                ResolveView::Block { system_time, .. } => system_time,
            },
        })
    }

    /// A refused row surfaces as `DataPlane(RejectedAuthz)`, same as a direct
    /// predicate `UPDATE`/`DELETE` — both go through `admit_columnar_row`.
    ///
    /// The pass runs where the collection's home group serves a read: here
    /// when this node replicates the group, on the group's leader otherwise.
    /// The policy decision rides in the op's `rls_write_check`, so the owner
    /// judges each row against the same identity this node would.
    async fn resolve(
        &self,
        state: &SharedState,
        ctx: WriteResolveContext,
        op: PhysicalPlan,
    ) -> crate::Result<ResolvedRows> {
        let collection = self.collection.as_str();
        let resp = dispatch_local_traced(
            state,
            ctx.tenant_id,
            ctx.database_id,
            collection,
            op,
            match self.view {
                ResolveView::Committed => None,
                ResolveView::Block { txn_id, .. } => Some(txn_id),
            },
            ctx.trace_id,
        )
        .await?;
        if resp.status != Status::Ok {
            return Err(match resp.error_code {
                Some(code) => crate::Error::DataPlane(*code),
                None => crate::Error::Dispatch {
                    detail: format!(
                        "columnar predicate DML: resolve on '{collection}' returned status {:?} \
                         with no error code",
                        resp.status
                    ),
                },
            });
        }

        if !self.is_update {
            return decode_resolved_deletes(collection, &resp.payload);
        }
        let entries = decode_resolved_updates(collection, &resp.payload)?;
        bind_moved_rows(state, ctx, collection, entries).await
    }

    fn apply(&self, resolved: ResolvedRows) -> crate::Result<PhysicalPlan> {
        Ok(PhysicalPlan::Columnar(match resolved {
            ResolvedRows::Update {
                rows,
                expected_versions,
                new_surrogates,
            } => ColumnarOp::ResolvedUpdate {
                collection: self.collection.clone(),
                rows,
                expected_versions,
                system_from: None,
                rls_write_check: RlsWriteCheck::decided_earlier_in_request(),
                returning: self.returning.clone(),
                rls_filters: self.rls_filters.clone(),
                new_surrogates,
            },
            ResolvedRows::Delete {
                pks,
                expected_versions,
            } => ColumnarOp::ResolvedDelete {
                collection: self.collection.clone(),
                pks,
                expected_versions,
                system_from: None,
                rls_write_check: RlsWriteCheck::decided_earlier_in_request(),
                provenance: None,
                returning: self.returning.clone(),
                rls_filters: self.rls_filters.clone(),
            },
            ResolvedRows::Kv { .. }
            | ResolvedRows::Document { .. }
            | ResolvedRows::Vector { .. }
            | ResolvedRows::Timeseries { .. }
            | ResolvedRows::GraphEdgeDeleteAdmitted { .. } => {
                return Err(crate::Error::Internal {
                    detail: format!(
                        "columnar write resolver for '{}' was handed another engine's \
                         resolution; resolver_for_plan dispatched the wrong engine",
                        self.collection
                    ),
                });
            }
        }))
    }
}

/// Decode the flat MessagePack payload of `ColumnarOp::ResolveDml` for an
/// update.
fn decode_resolved_updates(
    collection: &str,
    payload: &[u8],
) -> crate::Result<Vec<ResolvedUpdateEntry>> {
    zerompk::from_msgpack(payload).map_err(|e| crate::Error::Codec {
        detail: format!(
            "columnar predicate DML: could not decode resolved rows for '{collection}': {e}"
        ),
    })
}

/// Decode the flat MessagePack payload of `ColumnarOp::ResolveDml` for a
/// delete into [`ResolvedRows`].
fn decode_resolved_deletes(collection: &str, payload: &[u8]) -> crate::Result<ResolvedRows> {
    let entries: Vec<(Value, i64)> =
        zerompk::from_msgpack(payload).map_err(|e| crate::Error::Codec {
            detail: format!(
                "columnar predicate DML: could not decode resolved pks for '{collection}': {e}"
            ),
        })?;
    let (pks, expected_versions): (Vec<_>, Vec<_>) = entries.into_iter().unzip();
    Ok(ResolvedRows::Delete {
        pks,
        expected_versions,
    })
}

#[cfg(test)]
#[path = "columnar_tests.rs"]
mod tests;
