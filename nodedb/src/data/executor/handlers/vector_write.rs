// SPDX-License-Identifier: BUSL-1.1

//! Batch vector insert and node-id–based vector delete handlers.
//!
//! Extracted from `vector.rs` to keep file sizes within the 500-line limit.

use nodedb_types::Surrogate;
use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::vector_upsert::decode_payload_lowercased;
use crate::data::executor::task::ExecutionTask;
use crate::types::TenantId;
use nodedb_types::DatabaseId;

impl CoreLoop {
    /// Execute batch vector insert (always to the default/unnamed field).
    pub(in crate::data::executor) fn execute_vector_batch_insert(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        collection: &str,
        vectors: &[Vec<f32>],
        dim: usize,
        surrogates: &[Surrogate],
    ) -> Response {
        debug!(core = self.core_id, %collection, dim, count = vectors.len(), "vector batch insert");
        let database_id = task.request.database_id.as_u64();
        // Every vector is checked before any is inserted, so a dimension
        // refusal applies nothing.
        if let Some(bad) = vectors.iter().find(|vector| vector.len() != dim) {
            return self.response_error(task, super::vector::dimension_mismatch(dim, bad.len()));
        }
        // Every vector carries its own bound surrogate.
        if surrogates.len() != vectors.len() {
            return self.response_error(
                task,
                ErrorCode::RejectedPrevalidation {
                    reason: format!(
                        "vector batch into '{collection}' carries {} surrogates for {} vectors",
                        surrogates.len(),
                        vectors.len()
                    ),
                },
            );
        }
        if let Some(refusal) = surrogates.iter().find_map(|surrogate| {
            super::unbound_surrogate::refuse_unbound("vector", collection, *surrogate)
        }) {
            return self.response_error(task, refusal);
        }
        // Every vector holds `dim` floats, so one measure holds the batch to
        // the row image limit before any vector is inserted.
        if let Some(surrogate) = surrogates.first()
            && let Err(e) = crate::data::executor::row_image_native::check_vector_row(
                collection,
                || surrogate.as_u32().to_string(),
                "",
                dim,
                &std::collections::HashMap::new(),
                0,
            )
        {
            return self.response_error(task, e);
        }
        let index_key = CoreLoop::vector_index_key(database_id, tid, collection, "");
        // A committed-redo install seals once the whole record landed.
        let defer_seal = self.recording_redo_undo();
        let ordinal = self.bitemporal_ordinal();
        match self.get_or_create_vector_index(database_id, tid, collection, dim, "") {
            Ok(collection_ref) => {
                if let Err(e) = collection_ref.insert_batch_at(vectors, surrogates, ordinal) {
                    return self.response_error(task, crate::Error::from(e));
                }
                if !defer_seal {
                    self.settle_vector_collection(&index_key);
                }
                self.checkpoint_coordinator
                    .mark_dirty("vector", vectors.len());
                // Record this write per surrogate, so the newest-ordinal cache
                // commit validation reads holds this batch.
                for s in surrogates {
                    if let Err(e) = self.note_surrogate_write(task, tid, collection, s.as_u32()) {
                        return self.response_error(task, e);
                    }
                }
                if surrogates.is_empty()
                    && let Err(e) = self.note_collection_write(task, collection)
                {
                    return self.response_error(task, e);
                }
                match super::super::response_codec::encode_count("inserted", vectors.len()) {
                    Ok(bytes) => self.response_with_payload(task, bytes),
                    Err(e) => self.response_error(task, ErrorCode::from(e)),
                }
            }
            Err(err) => self.response_error(task, err),
        }
    }

    pub(in crate::data::executor) fn execute_vector_delete(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        collection: &str,
        vector_id: u32,
    ) -> Response {
        debug!(core = self.core_id, %collection, vector_id, "vector delete");
        // Resolve the actual index key. An index on the unnamed vector field
        // (and data synced from NodeDB-Lite) keys on the bare collection.
        // A named field keys on `"{collection}:{field}"`. Try the bare key
        // first, then scan for a field-suffixed key under the same
        // (database, tenant, collection).
        let database_id = task.request.database_id.as_u64();
        let tenant = TenantId::new(tid);
        let db = DatabaseId::new(database_id);
        let plain_key = (db, tenant, collection.to_string());
        let prefix = format!("{collection}:");
        let resolved_key = if self.vector_collections.contains_key(&plain_key) {
            Some(plain_key)
        } else {
            self.vector_collections
                .keys()
                .find(|(d, t, c)| *d == db && *t == tenant && c.starts_with(&prefix))
                .cloned()
        };
        let Some(index_key) = resolved_key else {
            return self.response_error(task, ErrorCode::NotFound);
        };

        // Capture the surrogate before deletion so we can fetch the
        // payload row from the sparse store and update the bitmap. The
        // bitmap stores node-id -> field-value membership; without the
        // original field values we cannot remove the entries cleanly, so
        // a row that does not read or decode refuses the delete.
        let surrogate_opt = self
            .vector_collections
            .get(&index_key)
            .and_then(|c| c.get_surrogate(vector_id));

        if let Some(surrogate) = surrogate_opt {
            let row_key = nodedb_types::StorageKey::for_surrogate(surrogate);
            // The row at its current version, so a bitemporal collection's
            // payload entries leave too. A read or decode error refuses the
            // delete before anything is removed. A row that is gone has no
            // payload entries to remove.
            let fields = match self.current_row_body(
                task.request.database_id.as_u64(),
                tid,
                collection,
                &row_key,
            ) {
                Ok(Some(bytes)) => match decode_payload_lowercased(&bytes) {
                    Ok(fields) => Some(fields),
                    Err(e) => {
                        let detail = e.to_string();
                        crate::diag::vector_payload_undecodable(collection, &detail);
                        return self.response_error(
                            task,
                            ErrorCode::Internal {
                                detail: format!(
                                    "vector delete: payload of the row behind vector \
                                     {vector_id} in '{collection}' does not decode: {detail}"
                                ),
                            },
                        );
                    }
                },
                Ok(None) => None,
                Err(e) => return self.response_error(task, ErrorCode::from(e)),
            };
            if let Some(fields) = fields
                && let Some(coll) = self.vector_collections.get_mut(&index_key)
            {
                coll.payload.delete_row(vector_id, &fields);
            }
        }

        // The node ends at the delete's system time: a read at an earlier
        // cut still finds it.
        let ordinal = self.bitemporal_ordinal();
        let Some(collection_ref) = self.vector_collections.get_mut(&index_key) else {
            return self.response_error(task, ErrorCode::NotFound);
        };
        if collection_ref.end_at(vector_id, ordinal) {
            self.checkpoint_coordinator.mark_dirty("vector", 1);
            // `vector_id` is the internal HNSW node id, not the cross-engine
            // surrogate — recording it as a `KeyRepr::Surrogate` would be a
            // wrong identity in a different key space. The write records its
            // collection only.
            if let Err(e) = self.note_collection_write(task, collection) {
                return self.response_error(task, e);
            }
            self.response_ok(task)
        } else {
            self.response_error(task, ErrorCode::NotFound)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bridge::envelope::{
        Admission, ExemptReason, PhysicalPlan, Priority, Request, Status,
    };
    use crate::data::executor::core_loop::CoreLoop;
    use crate::types::{Lsn, ReadConsistency, RequestId, TraceId, VShardId};
    use nodedb_bridge::buffer::RingBuffer;
    use nodedb_physical::physical_plan::VectorOp;
    use std::time::{Duration, Instant};

    struct CoreHarness {
        core: CoreLoop,
        _req_tx: nodedb_bridge::buffer::Producer<crate::bridge::dispatch::BridgeRequest>,
        _resp_rx: nodedb_bridge::buffer::Consumer<crate::bridge::dispatch::BridgeResponse>,
        _dir: tempfile::TempDir,
    }

    fn make_core() -> CoreHarness {
        use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};

        let dir = tempfile::tempdir().expect("tempdir");
        let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
        let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
        let core = CoreLoop::open(
            crate::data::executor::core_loop::CoreOpenParams::unencrypted(
                0,
                req_rx,
                resp_tx,
                dir.path(),
                std::sync::Arc::new(nodedb_types::OrdinalClock::new()),
                crate::data::executor::core_loop::test_governor(),
            ),
        )
        .expect("open core");
        CoreHarness {
            core,
            _req_tx: req_tx,
            _resp_rx: resp_rx,
            _dir: dir,
        }
    }

    /// A task carrying `wal_lsn` so `note_collection_write` (gated on
    /// `task.wal_lsn().is_some()`) actually fires, mirroring a live write
    /// dispatched with an allocated WAL LSN.
    fn make_task_with_lsn(lsn: u64) -> ExecutionTask {
        ExecutionTask::new(Request {
            request_id: RequestId::new(1),
            tenant_id: TenantId::new(1),
            database_id: DatabaseId::DEFAULT,
            vshard_id: VShardId::new(0),
            stream: crate::bridge::envelope::RequestStream::Internal,
            plan: PhysicalPlan::Vector(VectorOp::Search {
                collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
                query_vector: Vec::new(),
                top_k: Some(0),
                ef_search: 0,
                metric: Some(nodedb_types::vector_distance::DistanceMetric::L2),
                filter_bitmap: None,
                field_name: String::new(),
                rls_filters: Vec::new(),
                filters: Vec::new(),
                inline_prefilter_plan: None,
                ann_options: Default::default(),
                skip_payload_fetch: false,
                payload_filters: Vec::new(),
                system_time: nodedb_types::SystemTimeScope::Current,
            }),
            deadline: Instant::now() + Duration::from_secs(5),
            priority: Priority::Normal,
            trace_id: TraceId::ZERO,
            consistency: ReadConsistency::Strong,
            idempotency_key: None,
            event_source: crate::event::EventSource::User,
            user_roles: Vec::new(),
            user_id: None,
            statement_digest: None,
            txn_id: None,
            wal_lsn: Some(Lsn::new(lsn)),
            resolved_now_ms: None,
            commit_hlc: None,
            system_ordinal: None,
            config_pins: None,
            admission: Admission::Exempt(ExemptReason::Read),
        })
    }

    /// The funnel cancels the batch's record on a dimension refusal, so the
    /// refusal must leave no vector of the batch behind.
    #[test]
    fn a_wrong_dimension_late_in_the_batch_inserts_no_vector() {
        let mut h = make_core();
        let task = make_task_with_lsn(12);
        let vectors = vec![vec![1.0, 2.0], vec![3.0, 4.0, 5.0]];
        let surrogates = vec![Surrogate::new(1), Surrogate::new(2)];

        let response =
            h.core
                .execute_vector_batch_insert(&task, 1, "docs", &vectors, 2, &surrogates);

        assert_eq!(response.status, Status::Error);
        let key = CoreLoop::vector_index_key(0, 1, "docs", "");
        assert_eq!(
            h.core.vector_collections.get(&key).map_or(0, |c| c.len()),
            0,
            "the vector before the bad one is not inserted"
        );
    }

    /// Every vector of a batch carries its own bound surrogate: a batch short
    /// of surrogates, or carrying `Surrogate::ZERO`, is refused whole.
    #[test]
    fn a_batch_without_a_bound_surrogate_per_vector_inserts_no_vector() {
        let mut h = make_core();
        let task = make_task_with_lsn(13);
        let vectors = vec![vec![1.0, 2.0], vec![3.0, 4.0]];
        for surrogates in [
            vec![Surrogate::new(1)],
            vec![Surrogate::new(1), Surrogate::ZERO],
        ] {
            let response =
                h.core
                    .execute_vector_batch_insert(&task, 1, "docs", &vectors, 2, &surrogates);
            assert!(matches!(
                response.error_code.as_deref(),
                Some(ErrorCode::RejectedPrevalidation { .. })
            ));
        }
        let key = CoreLoop::vector_index_key(0, 1, "docs", "");
        assert_eq!(
            h.core.vector_collections.get(&key).map_or(0, |c| c.len()),
            0,
            "no vector of a refused batch is inserted"
        );
    }

    #[test]
    fn vector_delete_notes_its_write() {
        let mut h = make_core();
        // Insert directly against the engine (bypassing the insert handler)
        // so the only write note under test is the delete's.
        let surrogate = Surrogate::new(500);
        let vector_id = {
            let coll = h
                .core
                .get_or_create_vector_index(0, 1, "docs", 2, "")
                .expect("create index");
            coll.insert_with_surrogate(vec![1.0, 2.0], surrogate)
                .unwrap()
        };
        // The internal node id must differ from the surrogate for this test
        // to actually distinguish the two key spaces.
        assert_ne!(vector_id, surrogate.as_u32());

        let task = make_task_with_lsn(51);
        let response = h.core.execute_vector_delete(&task, 1, "docs", vector_id);
        assert_eq!(response.status, Status::Ok);

        assert_eq!(
            h.core.watermark,
            Lsn::new(51),
            "vector delete must note its write"
        );
    }
}
