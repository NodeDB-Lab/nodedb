// SPDX-License-Identifier: BUSL-1.1

use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response, WriteSetEntry};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::enforcement::period_lock::PeriodDocEncoding;
use crate::data::executor::enforcement::{append_only, retention, write_hook};
use crate::data::executor::handlers::partial_refusal::refusal_after_rows;
use crate::data::executor::handlers::returning_doc;
use crate::data::executor::handlers::returning_rows;
use crate::data::executor::handlers::rls_write_gate;
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;
use nodedb_physical::physical_plan::{
    OllpPredictedEdge, ResolvedSumTarget, ReturningSpec, StorageMode,
};

use super::delete_cascade::{BulkDeleteRowCascade, TextFlush};
use crate::data::executor::handlers::point::delete_version::CurrentRowRemoval;

/// OLLP prediction inputs threaded to `execute_bulk_delete`: the predicted
/// matched-doc surrogate set and the predicted implicit-edge set. Both are
/// verified against the actual scan at admission time, returning
/// [`ErrorCode::OllpRetryRequired`] on any divergence (predicate drift or
/// edge-content drift) before any write occurs. Bundled into one struct to keep
/// the handler signature within the argument-count budget.
pub(in crate::data::executor) struct OllpPrediction<'a> {
    pub surrogates: Option<&'a [u32]>,
    pub edges: Option<&'a [OllpPredictedEdge]>,
}

/// Borrowed arguments for [`CoreLoop::execute_bulk_delete`], grouped so the
/// handler stays within the argument-count limit.
pub(in crate::data::executor) struct BulkDeleteParams<'a> {
    pub collection: &'a str,
    pub filter_bytes: &'a [u8],
    pub returning: Option<&'a ReturningSpec>,
    /// Compiled RLS read policy gating the `RETURNING` rows. Empty = no policy.
    pub rls_filters: &'a [u8],
    /// Compiled RLS write policy gating the REMOVAL, decided per row against
    /// its pre-deletion image. A separate slot from `rls_filters`: that one
    /// bounds what may be shown back, this one bounds what may be removed.
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    /// Join-key VALUE → target row surrogate for every materialized-sum target
    /// the rows this predicate matches contribute to, resolved on the Control
    /// Plane from its recon scan of the same predicate.
    pub resolved_sum_targets: &'a [ResolvedSumTarget],
    pub ollp: OllpPrediction<'a>,
    /// The collection's declared `PRIMARY KEY` column, when it has one. Names
    /// each removed row in its redo entry and delete event.
    pub declared_primary_key: Option<&'a str>,
}

impl CoreLoop {
    /// Bulk delete: scan documents matching filters, delete all matches.
    ///
    /// Cascades to inverted index, secondary indexes, and graph edges.
    /// When `returning` is `None`, returns affected row count as JSON payload: `{"affected": N}`.
    /// When `returning` is `Some(spec)`, returns a `RowsPayload` with the pre-deletion documents.
    pub(in crate::data::executor) fn execute_bulk_delete(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        params: BulkDeleteParams<'_>,
        limit: Option<usize>,
    ) -> Response {
        let BulkDeleteParams {
            collection,
            filter_bytes,
            returning,
            rls_filters,
            rls_write_check,
            resolved_sum_targets,
            ollp,
            declared_primary_key,
        } = params;
        let ollp_predicted_surrogates = ollp.surrogates;
        let ollp_predicted_edges = ollp.edges;
        debug!(core = self.core_id, %collection, has_returning = returning.is_some(), "bulk delete");
        let database_id = task.request.database_id.as_u64();

        // Empty `filter_bytes` means "no WHERE clause" — match every row.
        // The matched set is each row's current version.
        let matching_ids = match super::decode_bulk_filters(filter_bytes)
            .and_then(|filters| self.current_matching_rows(database_id, tid, collection, &filters))
        {
            Ok(mut rows) => {
                if let Some(max) = limit {
                    rows.truncate(max);
                }
                rows.into_iter().map(|(key, _)| key).collect()
            }
            Err(e) => return self.response_error(task, ErrorCode::from(e)),
        };

        // Settle the apply set and run every leader-only pre-write
        // verification the plan's predictions call for. Any divergence returns
        // here, before the first row is removed. A delete assigns nothing, so
        // every matched row contributes the join value it currently holds and no
        // other.
        let apply_ids = match self.admit_bulk_predicate_write(
            database_id,
            tid,
            matching_ids,
            &super::BulkAdmission {
                collection,
                predicted_surrogates: ollp_predicted_surrogates,
                predicted_edges: ollp_predicted_edges,
                updates: &[],
                resolved_sum_targets,
            },
        ) {
            Ok(ids) => ids,
            Err(code) => return self.response_error(task, code),
        };

        // Gate secondary-vector maintenance once for the whole statement so a
        // collection with no vector field pays nothing. When a vector field is
        // present, each delete must also soft-delete the row's HNSW nodes and
        // drop its reverse-map entry — this handler cascades FTS, secondary
        // indexes, and graph edges but never the vector index, so a bulk delete
        // would otherwise leak vector nodes that keep scoring in KNN search.
        let has_vectors = self.collection_has_vectors(database_id, tid, collection);

        let config_key = (
            task.request.database_id,
            crate::types::TenantId::new(tid),
            collection.to_string(),
        );
        // The stored pre-image is a Binary Tuple on a strict collection and
        // MessagePack otherwise. Hoisted once for the whole statement so the
        // per-row decode below picks the matching decoder — the MessagePack
        // decoder accepts a Binary Tuple without erroring and yields a document
        // with none of the row's real columns.
        let strict_schema = self
            .doc_configs
            .get(&config_key)
            .and_then(|c| match &c.storage_mode {
                StorageMode::Strict { schema } => Some(schema.clone()),
                StorageMode::Schemaless => None,
            });

        // Append-only and legal hold refuse the statement outright, as they
        // refuse a point delete, before any row is removed. Every rule reads
        // the judged config: a pinned write judges by its proposer's rules.
        if let Some(config) = self.judged_doc_config(&config_key) {
            if let Err(code) = append_only::check_point_delete(collection, &config.enforcement) {
                return self.response_error(task, code);
            }
            if config.enforcement.has_legal_hold
                && let Err(code) =
                    retention::check_delete_allowed(collection, &config.enforcement, None, 0)
            {
                return self.response_error(task, code);
            }
        }
        let retention_config = self
            .judged_doc_config(&config_key)
            .filter(|config| config.enforcement.retention.is_some());

        // Gate every matched row on the collection's write policy BEFORE any
        // removal, so a rejected row cannot leave the rows ahead of it already
        // deleted. The pre-deletion image is the only image a delete has. A row
        // that is already absent is admitted: it removes nothing, so there is
        // no image for the policy to restrict.
        // The period lock is judged here too, on the same image: each row
        // below commits in its own transaction, so a lock judged there
        // refuses after the rows ahead of it were removed.
        let identity_column = self.identity_column(database_id, tid, collection);
        let gate_policy = !matches!(
            rls_write_check.decision(),
            nodedb_types::WriteGateDecision::AdmitAll
        );
        let period_lock = self
            .judged_doc_config(&config_key)
            .and_then(|config| config.enforcement.period_lock.as_ref());
        if gate_policy || period_lock.is_some() || retention_config.is_some() {
            for key in &apply_ids {
                let stored = match self.current_row_body(database_id, tid, collection, key) {
                    Ok(Some(bytes)) => bytes,
                    Ok(None) => continue,
                    Err(e) => return self.response_error(task, e),
                };
                if gate_policy
                    && let Err(e) = rls_write_gate::admit_stored_row(
                        rls_write_check,
                        rls_write_gate::GatedRow {
                            body: &stored,
                            identity: &key.to_identity(),
                            strict_schema: strict_schema.as_ref(),
                            identity_column: &identity_column,
                        },
                        tid,
                        collection,
                        &self.crs_context(),
                    )
                {
                    return self.response_error(task, e);
                }
                if let Some(config) = retention_config
                    && let Err(code) = retention::check_delete_allowed(
                        collection,
                        &config.enforcement,
                        retention::extract_created_at_secs(&stored),
                        self.enforcement_instant_ms(),
                    )
                {
                    return self.response_error(task, code);
                }
                if let Some(lock) = period_lock
                    && let Err(e) = self.check_period_lock_at(
                        database_id,
                        tid,
                        collection,
                        &stored,
                        PeriodDocEncoding::Stored,
                        lock,
                        resolved_sum_targets,
                    )
                {
                    return self.response_error(task, e);
                }
            }
        }

        // BALANCED, decided over the whole matched set BEFORE the first removal.
        // Each row below commits in its own transaction, so a check that ran
        // after the loop could only report a violation the earlier rows had
        // already made durable. A removal SUBTRACTS its row's amount, so
        // deleting one leg of a balanced journal is refused here — with nothing
        // deleted — while deleting a whole journal nets to zero and proceeds.
        match self.balanced_entries_for_stored_deletes(database_id, tid, collection, &apply_ids) {
            Ok(entries) => {
                if let Err(e) = self.settle_balanced_entries(database_id, tid, collection, entries)
                {
                    return self.response_error(task, e);
                }
            }
            Err(e) => return self.response_error(task, e),
        }

        // Delete each matching document with full cascade.
        let mut affected = 0u64;
        // One post-apply `Delete` redo entry per removed row, in commit order,
        // with the target rows its fold rewrote. The plan carries no
        // pre-dispatch record, so these entries are the removals' only WAL
        // record. A refusal after a row landed carries them too.
        let mut write_set: Vec<WriteSetEntry> = Vec::new();
        let mut returned_docs: Vec<nodedb_types::Value> = if returning.is_some() {
            Vec::with_capacity(apply_ids.len())
        } else {
            Vec::new()
        };
        // One system time closes every matched row, so the statement removes
        // them at one instant.
        let sys_from = match self.rows_version_ordinal(database_id, tid, collection, &apply_ids) {
            Ok(ordinal) => ordinal,
            Err(e) => return self.response_error(task, ErrorCode::from(e)),
        };
        // Removed rows whose text has not left the inverted index yet. It
        // leaves in batches, one write transaction each, ending each row's
        // text version at the statement's system time.
        let mut pending_text = super::delete_cascade::PendingText::at(sys_from);
        for storage_key in &apply_ids {
            // Capture the pre-deletion snapshot if RETURNING was requested.
            // `None` means the row was already gone. A row that IS there but
            // will not decode is a different answer: it would silently drop
            // out of RETURNING. A read error is a refusal too: read as an
            // absent row, it drops the row from RETURNING.
            let pre_delete_doc: Option<serde_json::Value> = if returning.is_some() {
                let decoded = self
                    .current_row_body(database_id, tid, collection, storage_key)
                    .and_then(|stored| {
                        stored
                            .map(|bytes| {
                                returning_doc::from_stored_json(
                                    &bytes,
                                    &storage_key.to_identity(),
                                    strict_schema.as_ref(),
                                    &identity_column,
                                )
                            })
                            .transpose()
                    });
                match decoded {
                    Ok(doc) => doc,
                    Err(e) => {
                        let code = refusal_after_rows(affected, e);
                        return self.bulk_delete_refusal(
                            task,
                            tid,
                            collection,
                            code,
                            &mut pending_text,
                            write_set,
                        );
                    }
                }
            } else {
                None
            };

            // The removal and the materialized-sum deltas it owes share ONE
            // transaction, so a debited target row can never outlive a removal
            // that did not commit. The stored bytes the removal hands back are
            // the row's only pre-image and the cheapest one available — the
            // separate `pre_delete_doc` read above exists for RETURNING, and is
            // not widened for this.
            let row_txn = match self.sparse.begin_write() {
                Ok(txn) => txn,
                Err(e) => {
                    let code = refusal_after_rows(affected, e);
                    return self.bulk_delete_refusal(
                        task,
                        tid,
                        collection,
                        code,
                        &mut pending_text,
                        write_set,
                    );
                }
            };
            // The row's current version leaves through the same per-row write
            // a point delete lands. A delete error refuses the statement:
            // read as an absent row, it leaves the row stored under a success.
            let removed = match self.remove_current_row_in_txn(
                &row_txn,
                CurrentRowRemoval {
                    database_id,
                    tid,
                    collection,
                    storage_key,
                    sys_from,
                },
            ) {
                Ok(removed) => removed,
                Err(e) => {
                    let code = refusal_after_rows(affected, e);
                    return self.bulk_delete_refusal(
                        task,
                        tid,
                        collection,
                        code,
                        &mut pending_text,
                        write_set,
                    );
                }
            };
            let deleted_bytes = removed.prior;
            let mut target_writes = Vec::new();
            if let Some(bytes) = deleted_bytes.as_deref() {
                match write_hook::run(
                    self,
                    &row_txn,
                    &write_hook::HookCtx {
                        target_unique: crate::data::executor::enforcement::unique::UniqueJudge::Row,
                        database_id,
                        tid,
                        collection,
                        resolved_targets: resolved_sum_targets,
                        deferred_sum_targets: &[],
                        wal_lsn: task.wal_lsn(),
                    },
                    write_hook::WriteImages::Delete {
                        old: write_hook::ImageBody::Stored(bytes),
                    },
                ) {
                    // The row's BALANCED contribution was settled for the whole
                    // statement above, before any row was removed; taking it
                    // again here would count the same removal twice.
                    Ok(outcome) => target_writes = outcome.target_writes,
                    // Dropping `row_txn` un-committed reverses both the removal
                    // and every target it had already debited.
                    Err(e) => {
                        let code = refusal_after_rows(affected, e);
                        return self.bulk_delete_refusal(
                            task,
                            tid,
                            collection,
                            code,
                            &mut pending_text,
                            write_set,
                        );
                    }
                }
            }
            if let Err(e) = row_txn.commit() {
                let code = refusal_after_rows(
                    affected,
                    ErrorCode::Internal {
                        detail: format!("bulk delete commit: {e}"),
                    },
                );
                return self.bulk_delete_refusal(
                    task,
                    tid,
                    collection,
                    code,
                    &mut pending_text,
                    write_set,
                );
            }
            // One durable redo entry per debited target row, naming the TARGET
            // collection: this statement's own redo describes the removed source
            // rows only, so without these a WAL-only restart leaves every total
            // as it stood before the delete.
            write_set.extend(write_hook::target_write_set(&target_writes));
            if let Some(bytes) = deleted_bytes.as_deref() {
                let cascaded = self.bulk_delete_row_cascade(
                    BulkDeleteRowCascade {
                        task,
                        database_id,
                        tid,
                        collection,
                        storage_key: *storage_key,
                        deleted_bytes: bytes,
                        tombstone_sys_from: sys_from,
                        strict_schema: strict_schema.as_ref(),
                        declared_primary_key,
                        has_vectors,
                        pre_delete_doc,
                        returning: returning.is_some(),
                    },
                    &mut write_set,
                    &mut returned_docs,
                );
                affected += 1;
                pending_text.push(storage_key.surrogate());
                if let Err(e) = cascaded {
                    let code = refusal_after_rows(affected, e);
                    return self.bulk_delete_refusal(
                        task,
                        tid,
                        collection,
                        code,
                        &mut pending_text,
                        write_set,
                    );
                }
                let flush = TextFlush::full_batch(tid, collection, affected);
                if let Err(code) = self.flush_deleted_text_at(task, flush, &mut pending_text) {
                    return self.refusal_with_landed_rows(task, code, write_set);
                }
            }
        }
        let flush = TextFlush::remainder(tid, collection, affected);
        if let Err(code) = self.flush_deleted_text_at(task, flush, &mut pending_text) {
            return self.refusal_with_landed_rows(task, code, write_set);
        }

        // Invalidate aggregate cache — a delete changes count(*) for this
        // collection. Only needed when at least one row was actually removed.
        if affected > 0 {
            self.invalidate_aggregate_cache_for_collection(
                task.request.database_id.as_u64(),
                tid,
                collection,
            );
        }

        debug!(core = self.core_id, %collection, affected, "bulk delete complete");

        // Every matched row committed, so an encode error answers with the
        // rows' entries as well.
        let mut response = if let Some(spec) = returning {
            match returning_rows::build_rows_payload(
                spec,
                rls_filters,
                &returned_docs,
                &self.crs_context(),
            ) {
                Ok(payload) => self.response_with_payload(task, payload),
                Err(e) => self.response_error(task, ErrorCode::from(e)),
            }
        } else {
            let result = serde_json::json!({ "affected": affected });
            match response_codec::encode_json_as_msgpack(&result) {
                Ok(payload) => self.response_with_payload(task, payload),
                Err(e) => self.response_error(task, ErrorCode::from(e)),
            }
        };
        response.write_set = write_set;
        response
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bridge::envelope::Status;
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
    use crate::data::executor::doc_format;
    use crate::engine::document::store::CollectionConfig;
    use crate::types::{DatabaseId, TenantId};
    use nodedb_physical::physical_plan::PeriodLockConfig;
    use nodedb_types::{StorageKey, Surrogate};

    const TID: u64 = 1;
    const COLLECTION: &str = "journal";

    fn seed(core: &mut CoreLoop, database_id: u64, surrogate: u32, row: serde_json::Value) {
        core.sparse
            .put(
                database_id,
                TID,
                COLLECTION,
                &StorageKey::for_surrogate(Surrogate(surrogate)),
                &doc_format::encode_to_msgpack(&row),
                core.bitemporal_ordinal(),
            )
            .expect("seed row");
    }

    /// A closed period holds one matched row. The refusal code claims
    /// nothing applied, so no matched row can be removed, including the rows
    /// the lock does not hold.
    #[test]
    fn a_period_lock_on_any_matched_row_removes_no_row() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        let task = make_default_task();
        let database_id = task.request.database_id.as_u64();
        let mut config = CollectionConfig::new(COLLECTION);
        config.enforcement.period_lock = Some(PeriodLockConfig {
            period_column: "fiscal_period".into(),
            ref_table: "fiscal_periods".into(),
            ref_pk: "period_key".into(),
            status_column: "status".into(),
            allowed_statuses: vec!["OPEN".into()],
        });
        core.doc_configs.insert(
            (
                DatabaseId::new(database_id),
                TenantId::new(TID),
                COLLECTION.to_string(),
            ),
            config,
        );
        seed(&mut core, database_id, 1, serde_json::json!({"amount": 1}));
        // No reference row resolves this period, so the lock refuses it.
        seed(
            &mut core,
            database_id,
            2,
            serde_json::json!({"amount": 2, "fiscal_period": "2026-01"}),
        );
        seed(&mut core, database_id, 3, serde_json::json!({"amount": 3}));

        let response = core.execute_bulk_delete(
            &task,
            TID,
            BulkDeleteParams {
                collection: COLLECTION,
                filter_bytes: &[],
                returning: None,
                rls_filters: &[],
                rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
                resolved_sum_targets: &[],
                ollp: OllpPrediction {
                    surrogates: None,
                    edges: None,
                },
                declared_primary_key: None,
            },
            None,
        );

        assert_eq!(response.status, Status::Error);
        assert!(
            matches!(
                response.error_code.as_deref(),
                Some(ErrorCode::PeriodLocked { .. })
            ),
            "got {:?}",
            response.error_code
        );
        for surrogate in [1, 2, 3] {
            let stored = core
                .sparse
                .get(
                    database_id,
                    TID,
                    COLLECTION,
                    &StorageKey::for_surrogate(Surrogate(surrogate)),
                )
                .expect("read row");
            assert!(stored.is_some(), "row {surrogate} must remain");
        }
    }

    fn delete_all(core: &mut CoreLoop, task: &ExecutionTask) -> Response {
        core.execute_bulk_delete(
            task,
            TID,
            BulkDeleteParams {
                collection: COLLECTION,
                filter_bytes: &[],
                returning: None,
                rls_filters: &[],
                rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
                resolved_sum_targets: &[],
                ollp: OllpPrediction {
                    surrogates: None,
                    edges: None,
                },
                declared_primary_key: None,
            },
            None,
        )
    }

    /// Append-only and legal hold refuse a predicate delete as they refuse a
    /// point delete, and no matched row is removed.
    #[test]
    fn append_only_and_legal_hold_refuse_a_predicate_delete() {
        for legal_hold in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let (mut core, _req, _resp) = make_core_with_dir(dir.path());
            let task = make_default_task();
            let database_id = task.request.database_id.as_u64();
            let mut config = CollectionConfig::new(COLLECTION);
            if legal_hold {
                config.enforcement.has_legal_hold = true;
            } else {
                config.enforcement.append_only = true;
            }
            core.doc_configs.insert(
                (
                    DatabaseId::new(database_id),
                    TenantId::new(TID),
                    COLLECTION.to_string(),
                ),
                config,
            );
            seed(&mut core, database_id, 1, serde_json::json!({"amount": 1}));
            seed(&mut core, database_id, 2, serde_json::json!({"amount": 2}));

            let response = delete_all(&mut core, &task);

            assert_eq!(response.status, Status::Error);
            let expected = if legal_hold {
                matches!(
                    response.error_code.as_deref(),
                    Some(ErrorCode::LegalHoldActive { .. })
                )
            } else {
                matches!(
                    response.error_code.as_deref(),
                    Some(ErrorCode::AppendOnlyViolation { .. })
                )
            };
            assert!(expected, "got {:?}", response.error_code);
            for surrogate in [1, 2] {
                let stored = core
                    .sparse
                    .get(
                        database_id,
                        TID,
                        COLLECTION,
                        &StorageKey::for_surrogate(Surrogate(surrogate)),
                    )
                    .expect("read row");
                assert!(stored.is_some(), "row {surrogate} must remain");
            }
        }
    }
}
