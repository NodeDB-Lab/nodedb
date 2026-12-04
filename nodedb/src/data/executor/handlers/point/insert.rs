// SPDX-License-Identifier: BUSL-1.1

//! PointInsert: write one document, probing existence under the same
//! write transaction so duplicate primary keys surface as
//! `unique_violation` (SQLSTATE 23505) instead of silently overwriting.
//!
//! Distinct from `PointPut` — that handler is by-design an upsert.
//! `PointInsert` is routed from SQL `INSERT` (and `INSERT ... ON CONFLICT
//! DO NOTHING` with `if_absent=true`).

use tracing::debug;

use crate::bridge::envelope::{Response, WriteSetEntry};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::redo_image::{WriteSetRow, versioned_point_images};
use crate::data::executor::enforcement::chain_guard::{self, AbandonedWrite, ChainGuard};
use crate::data::executor::enforcement::write_hook::{self, HookCtx, ImageBody, WriteImages};
use crate::data::executor::handlers::point::apply_put::PointPutParams;
use crate::data::executor::task::ExecutionTask;
use crate::engine::document::store::{RowIdentity, StorageKey};
use nodedb_physical::physical_plan::{
    ResolvedSumTarget, ReturningSpec, ValidTimeBounds, ValidTimeChange,
};
use nodedb_types::Surrogate;

/// Parameters for [`CoreLoop::execute_point_insert`].
pub(in crate::data::executor) struct PointInsertParams<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub collection: &'a str,
    pub document_id: &'a str,
    pub surrogate: Surrogate,
    pub value: &'a [u8],
    /// `INSERT ... ON CONFLICT DO NOTHING` flag: silently skip on a duplicate
    /// primary key instead of raising a `unique` constraint violation.
    pub if_absent: bool,
    /// When `Some`, project the STORED post-image per spec instead of
    /// reporting a bare affected count.
    pub returning: Option<&'a ReturningSpec>,
    /// Compiled read policy bounding which of those rows may be shown back.
    pub rls_filters: &'a [u8],
    /// The write policy judges the exact prepared post-image.
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    /// Join-key VALUE → target row surrogate for every materialized-sum target
    /// this insert may credit, resolved on the Control Plane at plan time. The
    /// Data Plane never derives it: the primary-key → surrogate map is catalog
    /// state that lives on the other side of the bridge.
    pub resolved_sum_targets: &'a [ResolvedSumTarget],
    /// Materialized-sum TARGET collections whose delta the Control Plane
    /// settled at plan time and appended as its own `ApplyBalanceDelta` task,
    /// homed on the target's vShard. This handler must not apply them as well.
    pub deferred_sum_targets: &'a [String],
    /// The valid interval the inserted version takes.
    pub valid_time: ValidTimeBounds,
}

impl CoreLoop {
    pub(in crate::data::executor) fn execute_point_insert(
        &mut self,
        p: PointInsertParams<'_>,
    ) -> Response {
        let PointInsertParams {
            task,
            tid,
            collection,
            document_id,
            surrogate,
            value,
            if_absent,
            returning,
            rls_filters,
            rls_write_check,
            resolved_sum_targets,
            deferred_sum_targets,
            valid_time,
        } = p;
        if let Some(refusal) = crate::data::executor::handlers::unbound_surrogate::refuse_unbound(
            "document", collection, surrogate,
        ) {
            return self.response_error(task, refusal);
        }
        let storage_key = StorageKey::for_surrogate(surrogate);
        let document_identity = RowIdentity::from_user_key(document_id);
        debug!(
            core = self.core_id,
            %collection, %document_id, if_absent,
            "point insert"
        );

        let database_id = task.request.database_id.as_u64();
        let hook_ctx = HookCtx {
            database_id,
            tid,
            collection,
            resolved_targets: resolved_sum_targets,
            deferred_sum_targets,
            wal_lsn: task.wal_lsn(),
            target_unique: crate::data::executor::enforcement::unique::UniqueJudge::Unit,
        };

        // Hash chaining marks the row before the write, so `build_stored_body`
        // writes its link into the stored body — not through the image funnel,
        // which only sees a write that has already been applied. This handler is
        // INSERT-shaped by construction, so every write it performs is a link.
        let prepared_note =
            match self.prepare_surrogate_write(task, tid, collection, surrogate.as_u32()) {
                Ok(note) => note,
                Err(error) => return self.response_error(task, error),
            };

        let mut chain = ChainGuard::begin(self, database_id, tid, collection);
        if let Err(e) = chain.chain_insert(self, surrogate, value) {
            return self.response_error(task, e);
        }

        let txn = match self.sparse.begin_write() {
            Ok(t) => t,
            Err(e) => {
                chain.restore(self);
                return self.response_error(task, e);
            }
        };

        // Existence probe inside the write transaction: linearizable with
        // the apply_point_put commit — no other writer can insert between
        // this check and our insert commit. Probe uses `document_id` as
        // the row key, which is how the primary key is encoded for strict
        // and schemaless collections alike (see `dml::convert_insert`).
        let exists_result =
            self.sparse
                .exists_in_txn(&txn, database_id, tid, collection, &storage_key);
        match exists_result {
            Ok(true) => {
                // Drop the txn without committing — no-op on redb. The chain
                // head was advanced before the probe, so put it back: no row
                // lands, so no link exists for it to cover.
                chain.restore(self);
                if if_absent {
                    // `INSERT ... ON CONFLICT DO NOTHING`: the row already
                    // exists, so nothing is inserted and the statement affects
                    // 0 rows. Reporting no count here let the renderer assume
                    // the default 1 and claim an insert that never happened.
                    //
                    // A `RETURNING` on the same statement must likewise ship an
                    // empty row set rather than the count shape: nothing was
                    // written, so there is no post-image to project, and a
                    // count payload would be decoded as a row set of the wrong
                    // shape by the RETURNING renderer.
                    let mut response = match returning {
                        Some(spec) => {
                            let identity_column =
                                self.identity_column(database_id, tid, collection);
                            self.stored_returning_response(
                                task,
                                spec,
                                rls_filters,
                                None,
                                &identity_column,
                                &[],
                            )
                        }
                        None => self.response_affected(task, 0),
                    };
                    // The pre-dispatch record carries the submitted row, which
                    // was not written: replay must never apply it.
                    response.write_set = vec![WriteSetEntry::cancel_forward(
                        surrogate.as_u32(),
                        document_identity,
                    )];
                    return response;
                }
                return self.response_error(
                    task,
                    crate::Error::RejectedConstraint {
                        collection: collection.to_string(),
                        constraint: "unique".to_string(),
                        detail: format!(
                            "duplicate key value '{document_id}' violates primary-key \
                             uniqueness on '{collection}'"
                        ),
                    },
                );
            }
            Ok(false) => {}
            Err(e) => {
                chain.restore(self);
                return self.response_error(task, e);
            }
        }

        // `apply_point_put` returns prior bytes if any — for PointInsert that
        // is `None` because the probe above already rejected the conflict case.
        let mut outcome = match self
            .prepare_point_put(
                &txn,
                PointPutParams {
                    database_id: task.request.database_id.as_u64(),
                    tid,
                    collection,
                    storage_key,
                    surrogate,
                    value,
                    index_text: true,
                    user_roles: &task.request.user_roles,
                    enforce: true,
                    unique: crate::data::executor::enforcement::unique::UniqueJudge::Row,
                    wal_lsn: task.wal_lsn(),
                    resolved_targets: resolved_sum_targets,
                    guards: crate::data::executor::enforcement::typeguard::GuardScope::Document,
                    valid_time: ValidTimeChange::replace_with(valid_time),
                },
            )
            .and_then(|prepared| {
                let prepared = prepared.with_identity(&document_identity);
                crate::data::executor::handlers::rls_write_gate::admit_installed_row(
                    rls_write_check,
                    prepared.installed(),
                    &document_identity,
                    &self.identity_column(database_id, tid, collection),
                    tid,
                    collection,
                    &self.crs_context(),
                )?;
                self.apply_prepared_point_put(&txn, prepared)
            }) {
            Ok(o) => o,
            Err(e) => {
                let e = chain_guard::abort_after_apply(
                    self,
                    &mut chain,
                    AbandonedWrite::row(database_id, tid, collection, &storage_key),
                    e,
                );
                return self.response_error(task, e);
            }
        };

        // The advanced head lands in the SAME transaction as the row whose hash
        // it is, so head and row commit or roll back as one unit.
        if let Err(e) = chain
            .settle_installed(self, surrogate, &mut outcome.installed)
            .and_then(|()| chain.persist_head(self, &txn))
        {
            let e = chain_guard::abort_after_apply(
                self,
                &mut chain,
                AbandonedWrite::row(database_id, tid, collection, &storage_key)
                    .undo(std::mem::take(&mut outcome.memory_undo)),
                e,
            );
            return self.response_error(task, e);
        }

        // Image-folding enforcement runs one level ABOVE `apply_point_put` and
        // inside THIS transaction, so a materialized-sum target write lands or
        // rolls back with the row that credited it. Both images describe the
        // actual stored mutation, including defaults, coercions, and generated fields.
        let enforcement = match write_hook::run(
            self,
            &txn,
            &hook_ctx,
            match outcome.prior_value.as_deref() {
                Some(old) => WriteImages::Update {
                    old: ImageBody::Stored(old),
                    new: ImageBody::Stored(&outcome.installed.stored),
                },
                None => WriteImages::Insert {
                    new: ImageBody::Stored(&outcome.installed.stored),
                },
            },
        ) {
            Ok(enforcement) => enforcement,
            Err(e) => {
                let e = chain_guard::abort_after_apply(
                    self,
                    &mut chain,
                    AbandonedWrite::row(database_id, tid, collection, &storage_key)
                        .undo(std::mem::take(&mut outcome.memory_undo)),
                    e,
                );
                return self.response_error(task, e);
            }
        };
        // Redo entries for the target rows this insert credited, attached to the
        // response below so the Control Plane journals each derived write
        // against its OWN collection — the statement's own redo names only the
        // source row.
        let target_write_set = write_hook::target_write_set(&enforcement.target_writes);
        let target_writes = enforcement.target_writes;

        if let Err(error) = self.check_source_and_targets_unique(
            &txn,
            database_id,
            tid,
            (collection, storage_key),
            &target_writes,
        ) {
            let error = chain_guard::abort_after_apply(
                self,
                &mut chain,
                AbandonedWrite::row(database_id, tid, collection, &storage_key)
                    .undo(std::mem::take(&mut outcome.memory_undo))
                    .targets(target_writes),
                error,
            );
            return self.response_error(task, error);
        }

        // BALANCED is settled before the commit, so a single-row insert of one
        // journal leg — unbalanced by the constraint's own definition when the
        // statement is its own transaction — leaves nothing behind.
        if let Err(e) =
            self.settle_balanced_entries(database_id, tid, collection, enforcement.balanced_entries)
        {
            let e = chain_guard::abort_after_apply(
                self,
                &mut chain,
                AbandonedWrite::row(database_id, tid, collection, &storage_key)
                    .undo(std::mem::take(&mut outcome.memory_undo))
                    .targets(target_writes),
                e,
            );
            return self.response_error(task, e);
        }

        let stored_value = &outcome.installed.stored;
        let prepared_response = if let Some(spec) = returning {
            let strict_schema = self.strict_schema_for(
                task.request.database_id,
                crate::types::TenantId::new(tid),
                collection,
            );
            self.prepare_stored_returning_response(
                task,
                spec,
                rls_filters,
                strict_schema.as_ref(),
                &self.identity_column(database_id, tid, collection),
                &[(&document_identity, stored_value.as_slice())],
            )
        } else {
            // The row was inserted: exactly one row affected.
            Ok(self.response_affected(task, 1))
        };
        let mut response = match prepared_response {
            Ok(response) => response,
            Err(error) => {
                let error = chain_guard::abort_after_apply(
                    self,
                    &mut chain,
                    AbandonedWrite::row(database_id, tid, collection, &storage_key)
                        .undo(std::mem::take(&mut outcome.memory_undo))
                        .targets(target_writes),
                    error,
                );
                return self.response_error(task, error);
            }
        };
        // The row's version key was decided here, so its stamped image
        // replaces the unstamped pre-dispatch record.
        let event = match self.prepare_installed_put_event(
            &WriteSetRow {
                database_id,
                tid,
                collection,
                identity: document_identity.clone(),
            },
            &outcome.installed,
            outcome.prior_value.as_deref(),
        ) {
            Ok(event) => event,
            Err(error) => {
                let error = chain_guard::abort_after_apply(
                    self,
                    &mut chain,
                    AbandonedWrite::row(database_id, tid, collection, &storage_key)
                        .undo(std::mem::take(&mut outcome.memory_undo))
                        .targets(target_writes),
                    error,
                );
                return self.response_error(task, error);
            }
        };
        let image = crate::bridge::envelope::WriteSetEntry::installed_put(
            surrogate.as_u32(),
            document_identity.clone(),
            outcome.installed.clone(),
            event.clone(),
        );
        response.write_set = versioned_point_images(image);
        response.write_set.extend(target_write_set);

        if let Err(e) = txn.commit() {
            self.seal_journalled();
            self.fail_stop_core(
                crate::data::executor::core_loop::fail_stop::FailStopCause::WriteSetUnpersisted,
                &format!("document commit outcome is unknown: {e}"),
            );
            let e = chain_guard::abort_after_apply(
                self,
                &mut chain,
                AbandonedWrite::row(database_id, tid, collection, &storage_key)
                    .undo(std::mem::take(&mut outcome.memory_undo))
                    .targets(target_writes),
                crate::Error::Storage {
                    engine: "sparse".into(),
                    detail: format!("commit: {e}"),
                },
            );
            return self.response_error(task, e);
        }

        self.checkpoint_coordinator.mark_dirty("sparse", 1);

        self.publish_surrogate_write(prepared_note, outcome.installed.version.sys_from);

        // Implicit graph-edge extraction now lives on the Control Plane
        // (`control/planner/implicit_edges/`): a `_from`/`_to` document is
        // mirrored as a `GraphOp::EdgePut` task BEFORE dispatch, so the edge is
        // homed and surrogate-resolved per endpoint and routes through the same
        // single-home/Calvin path as an explicit edge. The PointInsert handler
        // only writes the document; it no longer derives edges (which mis-homed
        // cross-shard edges by the document's vShard).

        // The plan's `document_id` is the identity INSERT minted for this
        // row, and the identity the WAL journals for it.
        self.emit_prepared_put_event(task, collection, document_identity.clone(), &event);

        response.watermark_lsn = self.watermark;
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

    const DB: u64 = 0;
    const TID: u64 = 1;
    /// The collection that drives the binding.
    const SOURCE: &str = "point_txns";
    /// The collection whose `balance` the binding maintains, sharing `SOURCE`'s
    /// vShard. Every test asserts the INLINE fold: the target row is seeded
    /// into, and read back out of, the SOURCE core's own document store.
    const TARGET: &str = "point_holders";

    /// The premise every test below rests on.
    #[test]
    fn the_fixture_is_co_resident() {
        assert!(
            crate::query::sum_target_is_co_resident(
                nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, SOURCE),
                TARGET,
            ),
            "'{SOURCE}' and '{TARGET}' must share a vShard: a cross-shard binding's balance \
             travels on its own task and is never folded into the source write's transaction"
        );
    }
    const A1: &str = "a1";
    const T1: Surrogate = Surrogate(4001);

    /// `SUM(amount)` per `account_id`, materialized onto the target's `balance`.
    fn binding() -> nodedb_physical::physical_plan::MaterializedSumBinding {
        nodedb_physical::physical_plan::MaterializedSumBinding {
            target_collection: TARGET.to_string(),
            target_column: "balance".to_string(),
            join_column: "account_id".to_string(),
            value_expr: nodedb_query::expr::SqlExpr::Column("amount".to_string()),
            declared_primary_key: None,
        }
    }

    fn resolved() -> Vec<ResolvedSumTarget> {
        vec![ResolvedSumTarget::new(TARGET, A1, T1)]
    }

    fn config_key(collection: &str) -> (DatabaseId, TenantId, String) {
        (
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            collection.to_string(),
        )
    }

    /// A source collection bound to the sum, and a target row starting at zero.
    fn seeded_core(dir: &std::path::Path) -> CoreLoop {
        let (mut core, _req, _resp) = make_core_with_dir(dir);

        let mut source = CollectionConfig::new(SOURCE);
        source.enforcement.materialized_sum_sources = vec![binding()];
        core.doc_configs.insert(config_key(SOURCE), source);
        core.doc_configs
            .insert(config_key(TARGET), CollectionConfig::new(TARGET));

        let seed = serde_json::json!({"id": A1, "balance": "0"});
        core.sparse
            .put(
                DB,
                TID,
                TARGET,
                &nodedb_types::StorageKey::for_surrogate(T1),
                &doc_format::encode_to_msgpack(&seed),
                core.bitemporal_ordinal(),
            )
            .expect("seed target row");
        core
    }

    /// A source row body, in the MessagePack every handler receives.
    fn entry(account: &str, amount: i64) -> Vec<u8> {
        doc_format::encode_to_msgpack(&serde_json::json!({
            "account_id": account,
            "amount": amount,
        }))
    }

    /// The balance the target row currently holds.
    fn balance(core: &CoreLoop, surrogate: Surrogate) -> String {
        let stored = core
            .sparse
            .get(
                DB,
                TID,
                TARGET,
                &nodedb_types::StorageKey::for_surrogate(surrogate),
            )
            .expect("read target")
            .expect("target row must exist");
        doc_format::decode_document(&stored)
            .expect("target row must decode")
            .get("balance")
            .and_then(|v| v.as_str())
            .expect("target row must carry a balance")
            .to_string()
    }

    fn insert(
        core: &mut CoreLoop,
        task: &ExecutionTask,
        surrogate: Surrogate,
        body: &[u8],
    ) -> Status {
        let targets = resolved();
        let document_id = format!("e{}", surrogate.as_u32());
        core.execute_point_insert(PointInsertParams {
            task,
            tid: TID,
            collection: SOURCE,
            document_id: &document_id,
            surrogate,
            value: body,
            if_absent: false,
            returning: None,
            rls_filters: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: &targets,
            deferred_sum_targets: &[],
            valid_time: Default::default(),
        })
        .status
    }

    #[test]
    fn point_insert_credits_the_target() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut core = seeded_core(dir.path());
        let task = make_default_task();

        assert_eq!(
            insert(&mut core, &task, Surrogate(11), &entry(A1, 25)),
            Status::Ok
        );
        assert_eq!(
            insert(&mut core, &task, Surrogate(12), &entry(A1, 75)),
            Status::Ok
        );

        assert_eq!(balance(&core, T1), "100", "both inserts must be totalled");
    }

    /// A hash-chained collection, exactly as DDL builds one: `HASH_CHAIN` implies
    /// `APPEND_ONLY`.
    fn chained_core(dir: &std::path::Path) -> CoreLoop {
        let (mut core, _req, _resp) = make_core_with_dir(dir);
        let mut config = CollectionConfig::new(SOURCE);
        config.enforcement.append_only = true;
        config.enforcement.hash_chain = true;
        core.doc_configs.insert(config_key(SOURCE), config);
        core
    }

    fn insert_chained(core: &mut CoreLoop, task: &ExecutionTask) -> Status {
        core.execute_point_insert(PointInsertParams {
            task,
            tid: TID,
            collection: SOURCE,
            document_id: "e1",
            surrogate: Surrogate(91),
            value: &entry(A1, 10),
            if_absent: false,
            returning: None,
            rls_filters: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: &[],
            deferred_sum_targets: &[],
            valid_time: Default::default(),
        })
        .status
    }

    /// The chain must actually be built by the autocommit INSERT path, or the
    /// refusal tests in `point/delete.rs` and `point/update/exec.rs` would pass
    /// over rows that carry no link at all.
    #[test]
    fn a_point_insert_links_the_row_into_the_chain() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut core = chained_core(dir.path());
        let task = make_default_task();

        assert_eq!(insert_chained(&mut core, &task), Status::Ok);

        let stored = core
            .sparse
            .get(
                DB,
                TID,
                SOURCE,
                &nodedb_types::StorageKey::for_surrogate(Surrogate(91)),
            )
            .expect("read back")
            .expect("row must exist");
        let doc = doc_format::decode_document(&stored).expect("decode");
        assert!(
            doc.get("_chain_hash").and_then(|v| v.as_str()).is_some(),
            "an autocommit INSERT into a hash-chained collection must store its link"
        );
        assert!(
            core.sparse
                .get_chain_head(DB, TID, SOURCE)
                .expect("read head")
                .is_some(),
            "and must persist the advanced head"
        );
    }
}
