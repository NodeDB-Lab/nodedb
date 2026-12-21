// SPDX-License-Identifier: BUSL-1.1

//! The reply and the staged images of one Calvin `RETURNING` plan.
//!
//! Each image is the full source row before projection. The reply projects
//! the same documents, so the two never disagree on a row. A document
//! or CRDT after-image is the row its install stores, derived by the
//! install's own steps (`install_image`), so the reply renders it. The
//! write set's locks hold every row the install reads at its staged state
//! from grant to install. A hash-chained document plan waits for the whole
//! slice, since its link follows every row the slice puts (`chained`).

use nodedb_physical::physical_plan::{PhysicalPlan, TimeseriesOp};
use nodedb_types::{Surrogate, Value};

use super::chained::ChainedPlan;
use super::crdt_writes::StagedCrdtWrite;
use super::images::{ReturningImageRow, RowLocation, staged_row_image};
use super::install_image::WrittenRow;
use super::reply::CalvinReply;
use super::staged_images::{PlanRows, plan_images};
use super::target::{CollKey, ReplyImage, ReturningTarget, RowEngine};
use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_write::row_values_to_user_object;
use crate::data::executor::handlers::timeseries::StampedIngest;
use crate::data::executor::handlers::transaction::overlay::{
    Staged, TouchedSlot, TxnOverlay, decode_staged_row,
};
use crate::data::executor::response_codec::StagedPlanImages;
use crate::data::executor::task::ExecutionTask;
use crate::engine::timeseries::ilp;
use crate::types::{TenantId, TxnId};
use crate::util::rmpv_value::rmpv_to_value;

/// What staging one `RETURNING` plan decides.
pub(super) struct PlanReturning {
    /// The reply the plan answers with.
    pub reply: CalvinReply,
    /// The plan's staged images.
    pub images: Option<StagedPlanImages>,
    /// A hash-chained plan, whose reply and images wait for the whole
    /// slice. `reply` and `images` stand empty for it.
    pub chained: Option<ChainedPlan>,
}

/// The plan a `RETURNING` reply stages for: its target, its staging start in
/// the overlay journal, its index in the stage's local slice, and the CRDT
/// row writes of the plans staged before it.
pub(super) struct ReturningPlan<'p, 't> {
    pub plan: &'p PhysicalPlan,
    pub target: &'t ReturningTarget<'p>,
    pub marker: usize,
    pub index: u32,
    pub earlier_crdt: &'t [StagedCrdtWrite],
}

impl CoreLoop {
    /// The reply and the images of a `RETURNING` plan.
    pub(super) fn calvin_returning_reply(
        &self,
        task: &ExecutionTask,
        txn_id: TxnId,
        tid: u64,
        at_plan: ReturningPlan<'_, '_>,
    ) -> Result<PlanReturning, ErrorCode> {
        let ReturningPlan {
            plan,
            target,
            marker,
            index,
            earlier_crdt,
        } = at_plan;
        let database_id = task.request.database_id;
        let coll_key: CollKey = (
            database_id,
            TenantId::new(tid),
            target.collection.to_string(),
        );
        let overlay = self
            .txn_overlays
            .get(&txn_id)
            .ok_or_else(|| ErrorCode::Internal {
                detail: "calvin RETURNING: the transaction overlay is missing after staging".into(),
            })?;
        let slots = overlay
            .slots_touched_since(marker, &coll_key)
            .map_err(ErrorCode::from)?;
        let at = RowLocation {
            engine: target.engine,
            database_id: database_id.as_u64(),
            tid,
            collection: target.collection,
            vector_field: target.vector_field,
        };
        let written = slots.iter().filter_map(|slot| match &slot.after {
            Some(Staged::Put(body)) => Some((slot, body.as_slice())),
            Some(Staged::Tombstone) | None => None,
        });

        let chained =
            matches!(target.engine, RowEngine::Document) && self.hash_chained(&coll_key)?;
        let rows = match (target.image, target.engine) {
            (ReplyImage::Before, RowEngine::Columnar) => self.calvin_columnar_before_rows(
                txn_id,
                &coll_key,
                target.collection,
                &slots,
                overlay,
            )?,
            (ReplyImage::Before, _) => {
                let rows =
                    self.calvin_removed_rows(&at, target, &slots, overlay.base_visible(&coll_key))?;
                self.calvin_image_docs(&at, &rows)?
            }
            (ReplyImage::After, RowEngine::Document) if chained => {
                return Ok(PlanReturning {
                    reply: CalvinReply::Rows(Vec::new()),
                    images: None,
                    chained: Some(ChainedPlan {
                        index,
                        coll_key,
                        spec: target.spec.clone(),
                        rls_filters: target.rls_filters.to_vec(),
                        rows: written
                            .map(|(slot, _)| (slot.doc_id.clone(), Surrogate::new(slot.surrogate)))
                            .collect(),
                    }),
                });
            }
            (ReplyImage::After, RowEngine::Document | RowEngine::Crdt) => {
                let written: Vec<WrittenRow<'_>> = written.collect();
                let rows = self.calvin_installed_rows(&at, plan, earlier_crdt, &written)?;
                self.calvin_image_docs(&at, &rows)?
            }
            (ReplyImage::After, RowEngine::Kv | RowEngine::Vector) => {
                let rows = written
                    .map(|(slot, body)| {
                        let (bytes, vector) = staged_row_image(target.engine, body)?;
                        Ok(ReturningImageRow {
                            identity: slot.doc_id.clone(),
                            surrogate: Surrogate::new(slot.surrogate),
                            bytes,
                            vector,
                        })
                    })
                    .collect::<Result<Vec<_>, ErrorCode>>()?;
                self.calvin_image_docs(&at, &rows)?
            }
            (ReplyImage::After, RowEngine::Columnar) => {
                self.calvin_columnar_after_rows(txn_id, &coll_key, target.collection, &slots)?
            }
            (ReplyImage::After, RowEngine::Timeseries) => {
                let docs = self.calvin_timeseries_docs(task, txn_id, tid, plan)?;
                PlanRows::keyed_by_ordinal(docs)?
            }
        };
        let reply =
            self.calvin_render_docs(target.engine, target.spec, target.rls_filters, &rows.docs)?;
        let images = plan_images(
            index,
            target.collection,
            target.rls_filters,
            rows,
            &self.crs_context(),
        )?;
        Ok(PlanReturning {
            reply: CalvinReply::Rows(reply),
            images: Some(images),
            chained: None,
        })
    }

    /// Whether `coll_key` links each row it stores into a hash chain. The
    /// chain link is row-body shape, so it reads the install config. `Err`
    /// when the collection's pin does not decode.
    fn hash_chained(&self, coll_key: &CollKey) -> Result<bool, ErrorCode> {
        Ok(self
            .install_doc_config(coll_key)
            .map_err(ErrorCode::from)?
            .is_some_and(|config| config.enforcement.hash_chain))
    }

    /// The documents of `rows`, each keyed by its row identity.
    pub(super) fn calvin_image_docs(
        &self,
        at: &RowLocation<'_>,
        rows: &[ReturningImageRow],
    ) -> Result<PlanRows, ErrorCode> {
        let docs = self.calvin_row_docs(at, rows)?;
        Ok(PlanRows {
            keys: rows
                .iter()
                .map(|row| row.identity.as_str().as_bytes().to_vec())
                .collect(),
            docs,
        })
    }

    /// The prior image of every row a delete removed: the row as an earlier
    /// plan of the transaction staged it, else its base row.
    fn calvin_removed_rows(
        &self,
        at: &RowLocation<'_>,
        target: &ReturningTarget<'_>,
        slots: &[TouchedSlot],
        base_visible: bool,
    ) -> Result<Vec<ReturningImageRow>, ErrorCode> {
        let mut rows = Vec::new();
        for slot in slots {
            if !matches!(slot.after, Some(Staged::Tombstone)) {
                continue;
            }
            let surrogate = Surrogate::new(slot.surrogate);
            let prior = match &slot.before {
                Some(Staged::Put(body)) => Some(staged_row_image(at.engine, body)?),
                Some(Staged::Tombstone) => None,
                None if base_visible => self
                    .calvin_removed_base_row(at, target, slot, surrogate)?
                    .map(|bytes| (bytes, None)),
                None => None,
            };
            if let Some((bytes, vector)) = prior {
                rows.push(ReturningImageRow {
                    identity: slot.doc_id.clone(),
                    surrogate,
                    bytes,
                    vector,
                });
            }
        }
        Ok(rows)
    }

    /// The base image of a row a delete removed. A vector-primary row whose
    /// node is bound but whose sidecar is absent has an empty image, as the
    /// live delete reports it.
    fn calvin_removed_base_row(
        &self,
        at: &RowLocation<'_>,
        target: &ReturningTarget<'_>,
        slot: &TouchedSlot,
        surrogate: Surrogate,
    ) -> Result<Option<Vec<u8>>, ErrorCode> {
        let base = self.calvin_base_row(at, &slot.doc_id, surrogate)?;
        match (base, target.vector_field) {
            (None, Some(field)) => {
                let index_key =
                    CoreLoop::vector_index_key(at.database_id, at.tid, at.collection, field);
                Ok(self
                    .vector_direct_node(&index_key, surrogate)
                    .map(|_| Vec::new()))
            }
            (base, _) => Ok(base),
        }
    }

    /// The rows of an unresolved timeseries ingest: the lines its resolve
    /// stamps, as the raw-scan row emitter renders them.
    fn calvin_timeseries_docs(
        &self,
        task: &ExecutionTask,
        txn_id: TxnId,
        tid: u64,
        plan: &PhysicalPlan,
    ) -> Result<Vec<Value>, ErrorCode> {
        let PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
            collection,
            payload,
            format,
            surrogates,
            ..
        }) = plan
        else {
            return Err(ErrorCode::Internal {
                detail: "calvin RETURNING: a timeseries reply target is not an ingest".into(),
            });
        };
        let database_id = task.request.database_id;
        let tenant = TenantId::new(tid);
        let coll_key: CollKey = (database_id, tenant, collection.as_str().to_string());
        // The instant the staged batch read, which resolve stamps its untimed
        // rows with.
        let now_ms = surrogates
            .first()
            .and_then(|first| {
                self.txn_overlays
                    .get(&txn_id)?
                    .ingest_now(&coll_key, first.as_u32())
            })
            .unwrap_or_else(|| self.ingest_stamp_ms());
        let lines = self.stamped_ingest_lines(StampedIngest {
            database_id,
            tid: tenant,
            collection: collection.as_str(),
            payload,
            format,
            now_ms,
        })?;
        let joined = lines.join("\n");
        let parsed = ilp::parse_batch(&joined).map_err(|e| ErrorCode::RejectedPrevalidation {
            reason: format!("calvin RETURNING: unparsable line protocol: {e}"),
        })?;
        let rows = self.preview_ilp_ingest_rows(
            task,
            tenant,
            collection.as_str(),
            parsed.lines(),
            now_ms,
        )?;
        Ok(rows.iter().map(rmpv_to_value).collect())
    }

    fn calvin_columnar_schema(
        &self,
        txn_id: TxnId,
        coll_key: &CollKey,
        collection: &str,
    ) -> Result<nodedb_types::columnar::ColumnarSchema, ErrorCode> {
        self.columnar_txn_schema(coll_key, Some(txn_id))
            .map_err(ErrorCode::from)?
            .ok_or_else(|| ErrorCode::Internal {
                detail: format!(
                    "calvin RETURNING: columnar collection '{collection}' has no engine after staging"
                ),
            })
    }

    fn calvin_columnar_after_rows(
        &self,
        txn_id: TxnId,
        coll_key: &CollKey,
        collection: &str,
        slots: &[TouchedSlot],
    ) -> Result<PlanRows, ErrorCode> {
        let written: Vec<(&TouchedSlot, &[u8])> = slots
            .iter()
            .filter_map(|slot| match &slot.after {
                Some(Staged::Put(body)) => Some((slot, body.as_slice())),
                Some(Staged::Tombstone) | None => None,
            })
            .collect();
        if written.is_empty() {
            return Ok(PlanRows::default());
        }
        let schema = self.calvin_columnar_schema(txn_id, coll_key, collection)?;
        let mut rows = PlanRows::default();
        for (slot, body) in written {
            let doc = decode_staged_row(body)
                .map(|row| row_values_to_user_object(&schema, &row))
                .ok_or_else(|| ErrorCode::Internal {
                    detail: format!(
                        "calvin RETURNING: staged columnar row {} of '{collection}' does not decode",
                        slot.surrogate
                    ),
                })?;
            rows.push(slot.doc_id.as_str().as_bytes().to_vec(), doc);
        }
        Ok(rows)
    }

    fn calvin_columnar_before_rows(
        &self,
        txn_id: TxnId,
        coll_key: &CollKey,
        collection: &str,
        slots: &[TouchedSlot],
        overlay: &TxnOverlay,
    ) -> Result<PlanRows, ErrorCode> {
        let removed: Vec<&TouchedSlot> = slots
            .iter()
            .filter(|slot| matches!(slot.after, Some(Staged::Tombstone)))
            .collect();
        if removed.is_empty() {
            return Ok(PlanRows::default());
        }
        let schema = self.calvin_columnar_schema(txn_id, coll_key, collection)?;
        let pending_cells = self
            .columnar_pending_layout(coll_key, Some(txn_id))
            .map_err(ErrorCode::from)?
            .map(|(_, cells)| cells)
            .unwrap_or_default();
        let base_visible = overlay.base_visible(coll_key);
        let mut rows = PlanRows::default();
        for slot in removed {
            let row_values = match &slot.before {
                Some(Staged::Put(body)) => {
                    Some(decode_staged_row(body).ok_or_else(|| ErrorCode::Internal {
                        detail: format!(
                            "calvin RETURNING: prior staged columnar row {} of '{collection}' \
                             does not decode",
                            slot.surrogate
                        ),
                    })?)
                }
                Some(Staged::Tombstone) => None,
                None if base_visible => {
                    let pk_bytes = overlay
                        .base_pk(coll_key, slot.surrogate)
                        .map_err(ErrorCode::from)?
                        .ok_or_else(|| ErrorCode::Internal {
                            detail: format!(
                                "calvin RETURNING: columnar base key missing for deleted row {} \
                                 of '{collection}'",
                                slot.surrogate
                            ),
                        })?;
                    let pk = nodedb_types::value_from_msgpack(&pk_bytes).map_err(|e| {
                        ErrorCode::Internal {
                            detail: format!(
                                "calvin RETURNING: columnar base key of '{collection}' does not \
                                 decode: {e}"
                            ),
                        }
                    })?;
                    let encoded_pk = nodedb_columnar::pk_index::encode_pk(&pk);
                    self.read_columnar_row_by_pk(coll_key, &encoded_pk)
                        .map_err(ErrorCode::from)?
                        .map(|mut r| {
                            r.extend_from_slice(&pending_cells);
                            r
                        })
                }
                None => None,
            };
            if let Some(row) = row_values {
                rows.push(
                    slot.doc_id.as_str().as_bytes().to_vec(),
                    row_values_to_user_object(&schema, &row),
                );
            }
        }
        Ok(rows)
    }
}

#[cfg(test)]
#[path = "returning_tests.rs"]
mod tests;
