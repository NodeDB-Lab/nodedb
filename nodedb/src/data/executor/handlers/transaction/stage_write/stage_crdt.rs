// SPDX-License-Identifier: BUSL-1.1

//! Statement-time staging for CRDT row writes (`CrdtOp::DocUpsert`,
//! `CrdtOp::DocDelete`, `CrdtOp::DocTruncate`) issued inside a
//! `BEGIN..COMMIT` block.
//!
//! A staged CRDT write lives only in the per-transaction overlay: the row
//! body a same-transaction read sees (point get, scan, indexed fetch), or a
//! tombstone. The collection's Loro state is untouched until COMMIT replays
//! the buffered plan through the live handler, which stays the sole durable
//! apply. CRDT constraint checks stay at COMMIT and replication.
//!
//! The staged body is built the way the live handler materializes one: the
//! row's typed fields normalized through `nodedb_crdt::loro_value` and
//! encoded as a native object (`crdt_row_body`), then through the put-body
//! encoder a document point write uses. A partial write merges the incoming fields
//! over the row's current body under BASE ∪ OVERLAY. A partial write on a
//! missing row creates it from the incoming fields alone and counts one row,
//! as the live `set_fields` does.
//!
//! `returning` and `rls_filters` shape a `RETURNING` row set, which the
//! dispatch loop refuses inside a transaction; the count is the whole reply.
//! Write-policy admission for a CRDT collection is decided at planning.

use nodedb_physical::physical_plan::{CrdtOp, ValidTimeBounds, ValidTimeChange};
use nodedb_types::{RowIdentity, Surrogate, Value};

use super::context::StageCtx;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::doc_format;
use crate::data::executor::handlers::control::convert::crdt_row_body;
use crate::data::executor::task::ExecutionTask;
use crate::types::TxnId;

type ValueMap = std::collections::HashMap<String, Value>;

impl CoreLoop {
    /// Route a `MetaOp::StageWrite` wrapping a `CrdtOp` to its staging path.
    pub(in crate::data::executor) fn execute_stage_crdt(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        op: &CrdtOp,
    ) -> Response {
        match op {
            CrdtOp::DocUpsert {
                collection,
                document_id,
                fields,
                surrogate,
                partial,
                // The verb decides the command tag on the Control Plane.
                verb: _,
                valid_time,
                // A row-returning write inside a transaction is refused by the
                // dispatch loop before staging; the count is the whole reply.
                returning: _,
                rls_filters: _,
            } => {
                let ctx = StageCtx::new(
                    task,
                    tid,
                    txn_id,
                    collection.as_str(),
                    RowIdentity::from_user_key(document_id),
                    *surrogate,
                );
                self.stage_crdt_doc_upsert(&ctx, fields, *partial, *valid_time)
            }
            CrdtOp::DocDelete {
                collection,
                document_id,
                surrogate,
                returning: _,
                rls_filters: _,
            } => {
                // An unbound key names no row: the delete matches nothing.
                let Some(surrogate) = surrogate else {
                    return self.stage_point_matched_nothing(task, tid, collection.as_str(), None);
                };
                let ctx = StageCtx::new(
                    task,
                    tid,
                    txn_id,
                    collection.as_str(),
                    RowIdentity::from_user_key(document_id),
                    *surrogate,
                );
                self.stage_crdt_doc_delete(&ctx)
            }
            CrdtOp::DocDeleteMany {
                collection,
                targets,
                returning: _,
                rls_filters: _,
            } => self.stage_crdt_doc_delete_many(task, tid, txn_id, collection.as_str(), targets),
            // The overlay hides every committed row from the transaction's
            // own reads. COMMIT replays the truncate through the live handler.
            CrdtOp::DocTruncate { collection, .. } => {
                self.stage_collection_truncate(task, tid, txn_id, collection.as_str())
            }
            CrdtOp::Read { .. }
            | CrdtOp::Apply { .. }
            | CrdtOp::ApplyAuthenticated { .. }
            | CrdtOp::ImportSnapshot { .. }
            | CrdtOp::SetConstraints { .. }
            | CrdtOp::DropConstraints { .. }
            | CrdtOp::ReadConstraints { .. }
            | CrdtOp::SetPolicy { .. }
            | CrdtOp::GetPolicy { .. }
            | CrdtOp::ReadAtVersion { .. }
            | CrdtOp::GetVersionVector { .. }
            | CrdtOp::ExportDelta { .. }
            | CrdtOp::RestoreToVersion { .. }
            | CrdtOp::CompactAtVersion { .. }
            | CrdtOp::ListInsert { .. }
            | CrdtOp::ListDelete { .. }
            | CrdtOp::ListMove { .. }
            | CrdtOp::PreviewApply { .. }
            | CrdtOp::BuildMergeDelta { .. } => self.stage_not_point_write(task),
        }
    }

    /// Stage a full replace (`partial == false`) or a per-field merge
    /// (`partial == true`) of a CRDT row's scalar fields.
    fn stage_crdt_doc_upsert(
        &mut self,
        ctx: &StageCtx<'_>,
        fields: &[u8],
        partial: bool,
        valid_time: ValidTimeChange,
    ) -> Response {
        if ctx.surrogate == Surrogate::ZERO {
            return self.response_error(
                ctx.task,
                ErrorCode::Internal {
                    detail: format!(
                        "staged crdt write for '{}' carries no surrogate",
                        ctx.document_id
                    ),
                },
            );
        }
        let incoming = match nodedb_physical::physical_plan::decode_fields_body(fields) {
            Ok(incoming) => incoming,
            Err(detail) => {
                return self.response_error(
                    ctx.task,
                    ErrorCode::DataException {
                        detail: format!("crdt doc upsert for '{}': {detail}", ctx.document_id),
                    },
                );
            }
        };

        let row = if partial {
            match self.stage_crdt_current_fields(ctx) {
                Ok(Some(mut current)) => {
                    current.extend(incoming);
                    current
                }
                Ok(None) => incoming,
                Err(e) => return self.response_error(ctx.task, e),
            }
        } else {
            incoming
        };

        // The change resolves over the interval this transaction sees, as
        // the COMMIT replay resolves it over the stored one.
        let valid = match self.stage_resolve_valid(ctx, valid_time) {
            Ok(valid) => valid,
            Err(e) => return self.response_error(ctx.task, e),
        };
        let body = match self.stage_crdt_encode_row(ctx, row, valid) {
            Ok(b) => b,
            Err(e) => return self.response_error(ctx.task, e),
        };
        if let Err(e) = self.stage_check_doc_constraints(
            &body,
            &ctx.document_id,
            ctx.database_id,
            ctx.tid,
            ctx.collection,
        ) {
            return self.response_error(ctx.task, e);
        }
        if let Err(e) = self.stage_put_valid(ctx, body, valid) {
            return self.response_error(ctx.task, e);
        }
        self.stage_count_response(ctx.task, 1)
    }

    /// Stage a tombstone for a CRDT row. A row absent under BASE ∪ OVERLAY
    /// removes nothing, matching the live handler's count.
    fn stage_crdt_doc_delete(&mut self, ctx: &StageCtx<'_>) -> Response {
        match self.stage_crdt_delete_target(ctx) {
            Ok(deleted) => self.stage_count_response(ctx.task, usize::from(deleted)),
            Err(e) => self.response_error(ctx.task, e),
        }
    }

    /// Stage a tombstone for each bound target of `CrdtOp::DocDeleteMany` and
    /// answer the total number of matched rows.
    fn stage_crdt_doc_delete_many(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        collection: &str,
        targets: &[nodedb_physical::physical_plan::CrdtDeleteTarget],
    ) -> Response {
        for target in targets {
            let Some(surrogate) = target.surrogate else {
                continue;
            };
            if let Some(refusal) =
                crate::data::executor::handlers::unbound_surrogate::refuse_unbound(
                    "crdt", collection, surrogate,
                )
            {
                return self.response_error(task, refusal);
            }
        }
        let mut matched = 0usize;
        for target in targets {
            let Some(surrogate) = target.surrogate else {
                continue;
            };
            let ctx = StageCtx::new(
                task,
                tid,
                txn_id,
                collection,
                RowIdentity::from_user_key(&target.document_id),
                surrogate,
            );
            match self.stage_crdt_delete_target(&ctx) {
                Ok(true) => matched += 1,
                Ok(false) => {}
                Err(e) => return self.response_error(task, e),
            }
        }
        self.stage_count_response(task, matched)
    }

    fn stage_crdt_delete_target(&mut self, ctx: &StageCtx<'_>) -> crate::Result<bool> {
        if self.stage_current_body(ctx)?.is_none() {
            return Ok(false);
        }
        self.txn_overlay_mut(ctx.txn_id).insert_tombstone(
            ctx.coll_key.clone(),
            ctx.surrogate.0,
            &ctx.document_id,
        )?;
        Ok(true)
    }

    /// The row's current fields under BASE ∪ OVERLAY, decoded typed through
    /// the collection's storage mode. `Ok(None)` when the row is absent.
    fn stage_crdt_current_fields(&self, ctx: &StageCtx<'_>) -> crate::Result<Option<ValueMap>> {
        let Some(bytes) = self.stage_current_body(ctx)? else {
            return Ok(None);
        };
        let schema = self.resolve_strict_schema(ctx.database_id, ctx.tid, ctx.collection);
        let doc = match schema.as_ref() {
            Some(schema) => {
                crate::data::executor::strict_format::binary_tuple_to_value(&bytes, schema)
                    .ok_or_else(|| crate::Error::Serialization {
                        format: "binary_tuple".into(),
                        detail: format!(
                            "staged crdt row '{}' ({} bytes) is not a Binary Tuple readable under \
                     the collection's strict schema",
                            ctx.document_id,
                            bytes.len()
                        ),
                    })?
            }
            None => doc_format::decode_document_value(&bytes)?,
        };
        match doc {
            Value::Object(fields) => Ok(Some(fields)),
            other => Err(crate::Error::Serialization {
                format: "msgpack".into(),
                detail: format!(
                    "staged crdt row '{}' is {}, expected an object",
                    ctx.document_id,
                    other.type_name()
                ),
            }),
        }
    }

    /// Encode `row` into the stored form the live materialization writes:
    /// Loro-normalized native object, then the document put-body pipeline.
    /// `valid` is the interval the staged version takes.
    fn stage_crdt_encode_row(
        &self,
        ctx: &StageCtx<'_>,
        row: ValueMap,
        valid: ValidTimeBounds,
    ) -> crate::Result<Vec<u8>> {
        let loro = nodedb_crdt::loro_value::value_to_loro(&Value::Object(row))?;
        let raw = crdt_row_body(&loro)?;
        self.stage_encode_put_body(
            ctx.database_id,
            ctx.tid,
            ctx.collection,
            ctx.surrogate,
            &raw,
            valid,
        )
    }
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::{CrdtDeleteTarget, CrdtOp, CrdtWriteVerb};
    use nodedb_types::{DatabaseId, QualifiedCollection, StorageKey, Surrogate};

    use crate::bridge::envelope::{PhysicalPlan, Status};
    use crate::data::executor::core_loop::CoreLoop;
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
    use crate::data::executor::doc_format;
    use crate::data::executor::handlers::transaction::overlay::Staged;
    use crate::data::executor::task::ExecutionTask;
    use crate::types::{TenantId, TxnId};

    #[test]
    fn doc_delete_many_stages_bound_rows_and_skips_unbound_or_absent() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx): (CoreLoop, _, _) = make_core_with_dir(dir.path());
        let txn_id = TxnId::new(12);
        let mut request = make_default_task().request;
        request.txn_id = Some(txn_id);
        let task = ExecutionTask::new(request);
        let tid = task.request.tenant_id.as_u64();

        // Seed base rows n1 (7) and n2 (8).
        let body = doc_format::encode_to_msgpack(&serde_json::json!({"a": "v"}));
        let ord = core.bitemporal_ordinal();
        for s in [7u32, 8u32] {
            core.sparse
                .put(
                    DatabaseId::DEFAULT.as_u64(),
                    tid,
                    "notes",
                    &StorageKey::for_surrogate(Surrogate::new(s)),
                    &body,
                    ord,
                )
                .expect("seed base row");
        }

        // Also stage an in-txn upsert for n3 (9) via DocUpsert.
        let fields =
            nodedb_physical::physical_plan::encode_fields_body(&std::collections::HashMap::from([
                (
                    "a".to_string(),
                    nodedb_types::Value::String("staged".into()),
                ),
            ]))
            .expect("encode fields");
        let upsert = PhysicalPlan::Crdt(CrdtOp::DocUpsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "notes"),
            document_id: "n3".to_string(),
            fields,
            surrogate: Surrogate::new(9),
            partial: false,
            verb: CrdtWriteVerb::Insert,
            valid_time: Default::default(),
            returning: None,
            rls_filters: Vec::new(),
        });
        assert_eq!(
            core.execute_stage_write(&task, tid, &upsert).status,
            Status::Ok
        );

        let delete_many = PhysicalPlan::Crdt(CrdtOp::DocDeleteMany {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "notes"),
            targets: vec![
                CrdtDeleteTarget {
                    document_id: "n1".to_string(),
                    surrogate: Some(Surrogate::new(7)),
                },
                CrdtDeleteTarget {
                    document_id: "n3".to_string(),
                    surrogate: Some(Surrogate::new(9)),
                },
                CrdtDeleteTarget {
                    document_id: "absent".to_string(),
                    surrogate: Some(Surrogate::new(10)),
                },
                CrdtDeleteTarget {
                    document_id: "ghost".to_string(),
                    surrogate: None,
                },
            ],
            returning: None,
            rls_filters: Vec::new(),
        });

        let resp = core.execute_stage_write(&task, tid, &delete_many);
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        let payload =
            nodedb_types::json_from_msgpack(resp.payload.as_bytes()).expect("decode affected");
        assert_eq!(payload["affected"], 2);

        let coll_key = (
            task.request.database_id,
            TenantId::new(tid),
            "notes".to_string(),
        );
        let overlay = core.txn_overlays.get(&txn_id).expect("overlay");
        assert_eq!(
            overlay.get(&coll_key, 7).expect("get 7").as_deref(),
            Some(&Staged::Tombstone)
        );
        assert_eq!(
            overlay.get(&coll_key, 9).expect("get 9").as_deref(),
            Some(&Staged::Tombstone)
        );
        assert_eq!(overlay.get(&coll_key, 8).expect("get 8").as_deref(), None);
        assert_eq!(overlay.get(&coll_key, 10).expect("get 10").as_deref(), None);

        // Re-running in the same txn sees the tombstones and matches 0.
        let second = core.execute_stage_write(&task, tid, &delete_many);
        assert_eq!(second.status, Status::Ok, "{:?}", second.error_code);
        let payload2 =
            nodedb_types::json_from_msgpack(second.payload.as_bytes()).expect("decode affected");
        assert_eq!(payload2["affected"], 0);
    }
}
