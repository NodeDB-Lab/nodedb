// SPDX-License-Identifier: BUSL-1.1

//! Columnar implementation of [`EngineWriteResolver`].
//!
//! Resolves a governed columnar predicate `UPDATE`/`DELETE` to the concrete
//! rows it writes, then rebuilds it as `ColumnarOp::ResolvedUpdate` /
//! `ResolvedDelete`.

use async_trait::async_trait;
use nodedb_types::{RlsWriteCheck, Value};

use crate::bridge::envelope::{PhysicalPlan, Status};
use crate::control::maintenance::clone_materializer::dispatch_local_traced;
use crate::control::state::SharedState;
use nodedb_physical::physical_plan::{ColumnarOp, ReturningSpec};

use super::resolved_rows::ResolvedRows;
use super::resolver::{EngineWriteResolver, WriteResolveContext};

/// A governed columnar predicate `UPDATE`/`DELETE`, extracted at interception.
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
}

/// The resolver for `op`, or `None` when it carries no live write predicate.
/// Exhaustive over `ColumnarOp` — a new op fails to compile here.
pub(super) fn resolver_for_columnar_op(op: &ColumnarOp) -> Option<Box<dyn EngineWriteResolver>> {
    let (collection, filters, updates, is_update, rls_write_check, returning, rls_filters) =
        match op
    {
        // The resolve reads the current state. A block's predicate write
        // stages and is never resolved here.
        ColumnarOp::Update {
            collection,
            filters,
            updates,
            system_from: _,
            rls_write_check,
            system_time: _,
            returning,
            rls_filters,
        } => (
            collection,
            filters,
            Some(updates),
            true,
            rls_write_check,
            returning,
            rls_filters,
        ),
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
    if !rls_write_check.has_predicate() {
        return None;
    }
    Some(Box::new(ColumnarWriteResolver {
        collection: collection.clone(),
        filters: filters.clone(),
        updates: updates.cloned().unwrap_or_default(),
        is_update,
        rls_write_check: rls_write_check.clone(),
        returning: returning.clone(),
        rls_filters: rls_filters.clone(),
    }))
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
            None,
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

        decode_resolved_payload(self.is_update, collection, &resp.payload)
    }

    fn apply(&self, resolved: ResolvedRows) -> crate::Result<PhysicalPlan> {
        Ok(PhysicalPlan::Columnar(match resolved {
            ResolvedRows::Update {
                rows,
                expected_versions,
            } => ColumnarOp::ResolvedUpdate {
                collection: self.collection.clone(),
                rows,
                expected_versions,
                system_from: None,
                rls_write_check: RlsWriteCheck::decided_earlier_in_request(),
                returning: self.returning.clone(),
                rls_filters: self.rls_filters.clone(),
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
            | ResolvedRows::GraphEdgeDeleteAdmitted => {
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

/// Decode the flat MessagePack payload produced by `ColumnarOp::ResolveDml`
/// into [`ResolvedRows`].
fn decode_resolved_payload(
    is_update: bool,
    collection: &str,
    payload: &[u8],
) -> crate::Result<ResolvedRows> {
    if is_update {
        let entries: Vec<(Value, Vec<Value>, i64)> =
            zerompk::from_msgpack(payload).map_err(|e| crate::Error::Codec {
                detail: format!(
                    "columnar predicate DML: could not decode resolved rows for \
                     '{collection}': {e}"
                ),
            })?;
        let (rows, expected_versions): (Vec<_>, Vec<_>) = entries
            .into_iter()
            .map(|(pk, values, version)| ((pk, values), version))
            .unzip();
        Ok(ResolvedRows::Update {
            rows,
            expected_versions,
        })
    } else {
        let entries: Vec<(Value, i64)> =
            zerompk::from_msgpack(payload).map_err(|e| crate::Error::Codec {
                detail: format!(
                    "columnar predicate DML: could not decode resolved pks for \
                     '{collection}': {e}"
                ),
            })?;
        let (pks, expected_versions): (Vec<_>, Vec<_>) = entries.into_iter().unzip();
        Ok(ResolvedRows::Delete {
            pks,
            expected_versions,
        })
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::{
        DatabaseId, QualifiedCollection, ReturningColumns, ReturningItem, SystemTimeScope,
    };

    use super::*;

    #[test]
    fn resolver_preserves_returning_and_rls_filters_on_resolved_ops() {
        let spec = ReturningSpec {
            columns: ReturningColumns::Named(vec![ReturningItem::Column {
                name: "id".to_string(),
                alias: None,
            }]),
            precommit: None,
        };
        let rls_filters = vec![1, 2, 3];
        let write_check = RlsWriteCheck::Predicate(vec![4, 5, 6]);
        let collection = QualifiedCollection::new(DatabaseId::DEFAULT, "items");

        let update_op = ColumnarOp::Update {
            collection: collection.clone(),
            filters: Vec::new(),
            updates: Vec::new(),
            system_from: None,
            rls_write_check: write_check.clone(),
            system_time: SystemTimeScope::Current,
            returning: Some(spec.clone()),
            rls_filters: rls_filters.clone(),
        };
        let resolver = resolver_for_columnar_op(&update_op).expect("update resolver");
        let resolved = resolver
            .apply(ResolvedRows::Update {
                rows: Vec::new(),
                expected_versions: vec![7],
            })
            .expect("apply update");
        match resolved {
            PhysicalPlan::Columnar(ColumnarOp::ResolvedUpdate {
                expected_versions,
                returning,
                rls_filters: filters,
                rls_write_check,
                ..
            }) => {
                assert_eq!(expected_versions, vec![7]);
                assert_eq!(returning, Some(spec.clone()));
                assert_eq!(filters, rls_filters);
                assert_eq!(rls_write_check, RlsWriteCheck::decided_earlier_in_request());
            }
            other => panic!("expected ResolvedUpdate, got {other:?}"),
        }

        let delete_op = ColumnarOp::Delete {
            collection,
            filters: Vec::new(),
            system_from: None,
            rls_write_check: write_check,
            system_time: SystemTimeScope::Current,
            returning: Some(spec.clone()),
            rls_filters: rls_filters.clone(),
            limit: None,
        };
        let resolver = resolver_for_columnar_op(&delete_op).expect("delete resolver");
        let resolved = resolver
            .apply(ResolvedRows::Delete {
                pks: Vec::new(),
                expected_versions: vec![9],
            })
            .expect("apply delete");
        match resolved {
            PhysicalPlan::Columnar(ColumnarOp::ResolvedDelete {
                expected_versions,
                returning,
                rls_filters: filters,
                rls_write_check,
                ..
            }) => {
                assert_eq!(expected_versions, vec![9]);
                assert_eq!(returning, Some(spec));
                assert_eq!(filters, rls_filters);
                assert_eq!(rls_write_check, RlsWriteCheck::decided_earlier_in_request());
            }
            other => panic!("expected ResolvedDelete, got {other:?}"),
        }
    }

    #[test]
    fn multicore_merged_resolve_dml_payload_round_trips_update_and_delete() {
        use crate::control::server::payload_merge::merge_msgpack_arrays;

        let expected_rows = vec![
            (
                Value::Integer(1),
                vec![Value::Integer(1), Value::String("a".into())],
            ),
            (
                Value::Integer(2),
                vec![Value::Integer(2), Value::String("b".into())],
            ),
        ];
        let expected_update_versions = vec![10_i64, 20_i64];
        let update_entries: Vec<(Value, Vec<Value>, i64)> = expected_rows
            .iter()
            .cloned()
            .zip(expected_update_versions.iter().copied())
            .map(|((pk, values), ver)| (pk, values, ver))
            .collect();
        let populated_update = zerompk::to_msgpack_vec(&update_entries).expect("encode update");
        let empty_update =
            zerompk::to_msgpack_vec(&Vec::<(Value, Vec<Value>, i64)>::new()).expect("encode empty");

        let merged_update =
            merge_msgpack_arrays(&[populated_update, empty_update]).expect("merge update");
        match decode_resolved_payload(true, "items", &merged_update).expect("decode update") {
            ResolvedRows::Update {
                rows,
                expected_versions,
            } => {
                assert_eq!(rows, expected_rows);
                assert_eq!(expected_versions, expected_update_versions);
            }
            _ => panic!("expected ResolvedRows::Update"),
        }

        let expected_pks = vec![Value::Integer(1), Value::Integer(2)];
        let expected_delete_versions = vec![30_i64, 40_i64];
        let delete_entries: Vec<(Value, i64)> = expected_pks
            .iter()
            .cloned()
            .zip(expected_delete_versions.iter().copied())
            .collect();
        let populated_delete = zerompk::to_msgpack_vec(&delete_entries).expect("encode delete");
        let empty_delete =
            zerompk::to_msgpack_vec(&Vec::<(Value, i64)>::new()).expect("encode empty");

        let merged_delete =
            merge_msgpack_arrays(&[empty_delete, populated_delete]).expect("merge delete");
        match decode_resolved_payload(false, "items", &merged_delete).expect("decode delete") {
            ResolvedRows::Delete {
                pks,
                expected_versions,
            } => {
                assert_eq!(pks, expected_pks);
                assert_eq!(expected_versions, expected_delete_versions);
            }
            _ => panic!("expected ResolvedRows::Delete"),
        }
    }
}
