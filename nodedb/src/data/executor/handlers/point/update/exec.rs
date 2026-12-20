// SPDX-License-Identifier: BUSL-1.1

//! The PointUpdate statement itself: read the row, decide, write, answer.
//!
//! Holds only the sequencing — read the current row, decide what the update
//! makes it, gate the write policy on that decision, persist, then re-index,
//! emit, and project. The two halves it delegates to are the ones with their
//! own rules: `post_image` computes bytes and may not touch storage, `persist`
//! touches storage and may not reinterpret bytes. Keeping the order here, in
//! one readable pass, is what makes the "nothing is written before the policy
//! gate" property checkable at a glance.

use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::valid_time::ValidTimeRow;
use crate::data::executor::enforcement::period_lock::PeriodDocEncoding;
use crate::data::executor::handlers::rls_write_gate;
use crate::data::executor::task::ExecutionTask;
use crate::engine::document::store::{RowIdentity, StorageKey};
use nodedb_physical::physical_plan::{
    ResolvedSumTarget, ReturningSpec, StorageMode, UpdateValue, ValidTimeChange,
};
use nodedb_types::Surrogate;

use super::persist::PointUpdatePersist;
use super::post_image::PointUpdateImage;

/// Parameters for `execute_point_update`.
pub(in crate::data::executor) struct PointUpdateParams<'a> {
    pub tid: u64,
    pub collection: &'a str,
    pub document_id: &'a str,
    /// `None` when the key is unbound in this database: the update matches
    /// no row.
    pub surrogate: Option<Surrogate>,
    pub updates: &'a [(String, UpdateValue)],
    pub returning: Option<&'a ReturningSpec>,
    /// Compiled RLS read policy gating the `RETURNING` rows. Empty = no policy.
    pub rls_filters: &'a [u8],
    /// Compiled RLS write policy gating the PERSIST, decided against the
    /// post-update image. A separate slot from `rls_filters`: that one bounds
    /// what may be shown back, this one bounds what may be written.
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    /// Join-key VALUE → target row surrogate for every materialized-sum target
    /// this update may touch — both sides of a join-key change. Resolved on the
    /// Control Plane at plan time.
    pub resolved_sum_targets: &'a [ResolvedSumTarget],
    /// Declared `PRIMARY KEY` column of a schemaless collection, `None`
    /// otherwise — see `PointUpdateImage::declared_primary_key`.
    pub declared_primary_key: Option<&'a str>,
    /// The valid-time change of the SET clause. The new version keeps the
    /// current version's interval except for the bounds this names.
    pub valid_time: ValidTimeChange,
}

impl CoreLoop {
    pub(in crate::data::executor) fn execute_point_update(
        &mut self,
        task: &ExecutionTask,
        params: PointUpdateParams<'_>,
    ) -> Response {
        let PointUpdateParams {
            tid,
            collection,
            document_id,
            surrogate,
            updates,
            returning,
            rls_filters,
            rls_write_check,
            resolved_sum_targets,
            declared_primary_key,
            valid_time,
        } = params;
        // A key unbound in this database names no row here.
        let Some(surrogate) = surrogate else {
            return self.point_dml_matched_nothing(task, returning, rls_filters);
        };
        let storage_key = StorageKey::for_surrogate(surrogate);
        let document_identity = RowIdentity::from_user_key(document_id);
        debug!(
            core = self.core_id,
            %collection,
            %document_id,
            fields = updates.len(),
            has_returning = returning.is_some(),
            "point update"
        );

        let config_key = (
            task.request.database_id,
            crate::types::TenantId::new(tid),
            collection.to_string(),
        );
        // `Some` exactly when the collection stores Binary Tuples. Held (not
        // just a bool) because the RETURNING projection below has to decode the
        // re-encoded post-image, and the MessagePack decoder accepts a Binary
        // Tuple without erroring — it would return a document with none of the
        // row's real columns rather than fail.
        let strict_schema = self
            .doc_configs
            .get(&config_key)
            .and_then(|c| match &c.storage_mode {
                StorageMode::Strict { schema } => Some(schema.clone()),
                StorageMode::Schemaless => None,
            });
        let is_strict = strict_schema.is_some();

        // Reject direct updates to generated columns. Each rule reads the
        // judged config: a pinned write judges by its proposer's rules.
        if let Some(config) = self.judged_doc_config(&config_key)
            && let Err(e) = crate::data::executor::handlers::generated::check_generated_readonly(
                updates,
                &config.enforcement.generated_columns,
            )
        {
            return self.response_error(task, e);
        }

        // Refuse the statement outright on a collection that declared its rows
        // immutable. A hash-chained collection is refused here for the reason
        // its links exist: `VERIFY_HASH_CHAIN` reports a rewritten row as a
        // break, so an admitted update reads as tampering.
        if let Some(config) = self.judged_doc_config(&config_key)
            && let Err(e) = crate::data::executor::enforcement::append_only::check_point_update(
                collection,
                &config.enforcement,
            )
        {
            return self.response_error(task, e);
        }

        let bitemporal = self.is_bitemporal(task.request.database_id.as_u64(), tid, collection);
        let database_id = task.request.database_id.as_u64();
        // The ordinal the apply stamps the row's new version with. A
        // `bitemporal=true` strict tuple carries it in its temporal columns.
        let sys_from_for_encode =
            match self.row_version_ordinal(database_id, tid, collection, &storage_key) {
                Ok(ordinal) => ordinal,
                Err(e) => return self.response_error(task, ErrorCode::from(e)),
            };
        match self.current_row_body(database_id, tid, collection, &storage_key) {
            Ok(Some(current_bytes)) => {
                // A period lock gates both images of an update: the PRE-image,
                // because a closed period must reject any edit to a row it
                // already holds, and the POST-image, because the update may
                // itself assign the period column into a closed period. Put
                // and delete each check the one image they have; update has
                // both, and skipping either admits a write put and delete
                // both refuse.
                if let Some(config) = self.judged_doc_config(&config_key)
                    && let Some(ref pl) = config.enforcement.period_lock
                    && let Err(e) = self.check_period_lock_at(
                        database_id,
                        tid,
                        collection,
                        &current_bytes,
                        PeriodDocEncoding::Stored,
                        pl,
                        resolved_sum_targets,
                    )
                {
                    return self.response_error(task, e);
                }

                // The new version keeps the stored version's interval except
                // for the bounds the SET clause names.
                let valid = match self.resolve_valid_time(
                    ValidTimeRow {
                        database_id,
                        tid,
                        collection,
                        key: &storage_key,
                    },
                    bitemporal,
                    valid_time,
                ) {
                    Ok(valid) => valid,
                    Err(e) => return self.response_error(task, ErrorCode::from(e)),
                };

                let updated_bytes = match self.build_point_update_image(PointUpdateImage {
                    config_key: &config_key,
                    current_bytes: &current_bytes,
                    updates,
                    is_strict,
                    bitemporal,
                    sys_from: sys_from_for_encode,
                    valid,
                    declared_primary_key,
                }) {
                    Ok(bytes) => bytes,
                    Err(e) => return self.response_error(task, e),
                };

                // The POST-image half of the period-lock check: refuses an
                // update that assigns the period column into a closed period,
                // even when the pre-image lived in an open one.
                if let Some(config) = self.judged_doc_config(&config_key)
                    && let Some(ref pl) = config.enforcement.period_lock
                    && let Err(e) = self.check_period_lock_at(
                        database_id,
                        tid,
                        collection,
                        &updated_bytes,
                        PeriodDocEncoding::Installed,
                        pl,
                        resolved_sum_targets,
                    )
                {
                    return self.response_error(task, e);
                }

                // State and transition constraints judge the change from the
                // stored row to the post-image, as they do for a put.
                if let Err(e) = self.check_stored_update_transitions(
                    &config_key,
                    collection,
                    &current_bytes,
                    &updated_bytes,
                    &task.request.user_roles,
                ) {
                    return self.response_error(task, e);
                }

                // Table-level CHECK constraints judge the actual merged + coerced
                // post-image (after generated columns and before any write).
                let identity_column = self.identity_column(database_id, tid, collection);
                if let Err(e) = self.check_stored_document_constraints(
                    &config_key,
                    &updated_bytes,
                    strict_schema.as_ref(),
                    Some(&document_identity),
                    &identity_column,
                ) {
                    return self.response_error(task, e);
                }

                // Gate the pre-image first so a caller cannot take over
                // another owner's row by rewriting the policy column.
                if let Err(e) = rls_write_gate::admit_stored_row(
                    rls_write_check,
                    rls_write_gate::GatedRow {
                        body: &current_bytes,
                        identity: &document_identity,
                        strict_schema: strict_schema.as_ref(),
                        identity_column: &identity_column,
                    },
                    tid,
                    collection,
                    &self.crs_context(),
                ) {
                    return self.response_error(task, e);
                }
                // Gate the persist on the collection's write policy, decided
                // against the post-update image the row will actually hold.
                // Placed after the generated columns are recomputed — a policy
                // may reference one — and before any store or index is touched,
                // so a rejected row leaves nothing behind.
                if let Err(e) = rls_write_gate::admit_stored_row(
                    rls_write_check,
                    rls_write_gate::GatedRow {
                        body: &updated_bytes,
                        identity: &document_identity,
                        strict_schema: strict_schema.as_ref(),
                        identity_column: &identity_column,
                    },
                    tid,
                    collection,
                    &self.crs_context(),
                ) {
                    return self.response_error(task, e);
                }

                let image = match self.capture_stored_document(
                    &config_key,
                    &updated_bytes,
                    crate::bridge::envelope::RowVersion {
                        sys_from: sys_from_for_encode,
                        valid_from_ms: valid.from_ms,
                        valid_until_ms: valid.until_ms,
                    },
                ) {
                    Ok(image) => image,
                    Err(error) => return self.response_error(task, error),
                };
                let prepared_note =
                    match self.prepare_surrogate_write(task, tid, collection, surrogate.as_u32()) {
                        Ok(note) => note,
                        Err(error) => return self.response_error(task, error),
                    };
                let prepared_response = match returning {
                    Some(spec) => self.prepare_stored_returning_response(
                        task,
                        spec,
                        rls_filters,
                        strict_schema.as_ref(),
                        &identity_column,
                        &[(&document_identity, updated_bytes.as_slice())],
                    ),
                    None => Ok(self.response_affected(task, 1)),
                };
                let mut response = match prepared_response {
                    Ok(response) => response,
                    Err(error) => return self.response_error(task, error),
                };
                let (write_set, event) = match self.persist_point_update(PointUpdatePersist {
                    database_id,
                    tid,
                    collection,
                    storage_key,
                    identity: document_identity.clone(),
                    image,
                    wal_lsn: task.wal_lsn(),
                    resolved_sum_targets,
                }) {
                    Ok(write_set) => write_set,
                    Err(error) => return self.response_error(task, error),
                };
                response.write_set = write_set;
                self.publish_surrogate_write(prepared_note, sys_from_for_encode);
                self.checkpoint_coordinator.mark_dirty("sparse", 1);
                self.emit_prepared_put_event(task, collection, document_identity, &event);
                response.watermark_lsn = self.watermark;
                response
            }
            Ok(None) => self.point_dml_matched_nothing(task, returning, rls_filters),
            Err(e) => self.response_error(task, e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bridge::envelope::Status;
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
    use crate::data::executor::doc_format;
    use crate::data::executor::handlers::point::insert::PointInsertParams;
    use crate::engine::document::store::CollectionConfig;
    use crate::types::{DatabaseId, TenantId};

    const DB: u64 = 0;
    const TID: u64 = 1;
    const SOURCE: &str = "point_txns";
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
    const A2: &str = "a2";
    const T1: Surrogate = Surrogate(4001);
    const T2: Surrogate = Surrogate(4002);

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
        vec![
            ResolvedSumTarget::new(TARGET, A1, T1),
            ResolvedSumTarget::new(TARGET, A2, T2),
        ]
    }

    fn config_key(collection: &str) -> (DatabaseId, TenantId, String) {
        (
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            collection.to_string(),
        )
    }

    /// A source collection bound to the sum, and two target rows starting at
    /// zero.
    fn seeded_core(dir: &std::path::Path) -> CoreLoop {
        let (mut core, _req, _resp) = make_core_with_dir(dir);

        let mut source = CollectionConfig::new(SOURCE);
        source.enforcement.materialized_sum_sources = vec![binding()];
        core.doc_configs.insert(config_key(SOURCE), source);
        core.doc_configs
            .insert(config_key(TARGET), CollectionConfig::new(TARGET));

        for (id, surrogate) in [(A1, T1), (A2, T2)] {
            let seed = serde_json::json!({"id": id, "balance": "0"});
            core.sparse
                .put(
                    DB,
                    TID,
                    TARGET,
                    &nodedb_types::StorageKey::for_surrogate(surrogate),
                    &doc_format::encode_to_msgpack(&seed),
                    core.bitemporal_ordinal(),
                )
                .expect("seed target row");
        }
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
            resolved_sum_targets: &targets,
            deferred_sum_targets: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
        })
        .status
    }

    #[test]
    fn point_update_moves_the_amount_when_the_join_key_changes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut core = seeded_core(dir.path());
        let task = make_default_task();
        let targets = resolved();

        assert_eq!(
            insert(&mut core, &task, Surrogate(41), &entry(A1, 60)),
            Status::Ok
        );
        assert_eq!(balance(&core, T1), "60");

        let moved = nodedb_types::json_to_msgpack(&serde_json::json!(A2)).expect("encode");
        let updates = vec![("account_id".to_string(), UpdateValue::Literal(moved))];
        let resp = core.execute_point_update(
            &task,
            PointUpdateParams {
                tid: TID,
                collection: SOURCE,
                document_id: "e41",
                surrogate: Some(Surrogate(41)),
                updates: &updates,
                returning: None,
                rls_filters: &[],
                rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
                resolved_sum_targets: &targets,
                declared_primary_key: None,
                valid_time: Default::default(),
            },
        );
        assert_eq!(resp.status, Status::Ok);

        assert_eq!(
            balance(&core, T1),
            "0",
            "the account the row left must lose the amount"
        );
        assert_eq!(
            balance(&core, T2),
            "60",
            "the account the row joined must gain it"
        );
    }

    #[test]
    fn point_update_deltas_the_amount_in_place() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut core = seeded_core(dir.path());
        let task = make_default_task();
        let targets = resolved();

        assert_eq!(
            insert(&mut core, &task, Surrogate(51), &entry(A1, 10)),
            Status::Ok
        );

        let raised = nodedb_types::json_to_msgpack(&serde_json::json!(35)).expect("encode");
        let updates = vec![("amount".to_string(), UpdateValue::Literal(raised))];
        let resp = core.execute_point_update(
            &task,
            PointUpdateParams {
                tid: TID,
                collection: SOURCE,
                document_id: "e51",
                surrogate: Some(Surrogate(51)),
                updates: &updates,
                returning: None,
                rls_filters: &[],
                rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
                resolved_sum_targets: &targets,
                declared_primary_key: None,
                valid_time: Default::default(),
            },
        );
        assert_eq!(resp.status, Status::Ok);
        assert_eq!(
            balance(&core, T1),
            "35",
            "the total must move by the difference, not by the new amount"
        );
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
            resolved_sum_targets: &[],
            deferred_sum_targets: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
        })
        .status
    }

    /// Rewriting a link has the same effect as removing one.
    #[test]
    fn an_update_on_a_hash_chained_collection_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut core = chained_core(dir.path());
        let task = make_default_task();
        assert_eq!(insert_chained(&mut core, &task), Status::Ok);

        let raised = nodedb_types::json_to_msgpack(&serde_json::json!(999)).expect("encode");
        let updates = vec![("amount".to_string(), UpdateValue::Literal(raised))];
        let resp = core.execute_point_update(
            &task,
            PointUpdateParams {
                tid: TID,
                collection: SOURCE,
                document_id: "e1",
                surrogate: Some(Surrogate(91)),
                updates: &updates,
                returning: None,
                rls_filters: &[],
                rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
                resolved_sum_targets: &[],
                declared_primary_key: None,
                valid_time: Default::default(),
            },
        );
        assert_eq!(resp.status, Status::Error);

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
        assert_eq!(
            doc.get("amount").and_then(|v| v.as_i64()),
            Some(10),
            "a refused update must leave the chained row byte-identical"
        );
    }

    /// A point update obeys the collection's state constraint: a declared
    /// transition is admitted, any other change of the column is refused.
    #[test]
    fn a_point_update_obeys_the_state_constraint() {
        use nodedb_physical::physical_plan::document::{StateTransitionDef, TransitionRule};

        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        let mut config = CollectionConfig::new(SOURCE);
        config.enforcement.state_constraints = vec![StateTransitionDef {
            name: "flow".to_string(),
            column: "status".to_string(),
            transitions: vec![TransitionRule {
                from: "draft".to_string(),
                to: "active".to_string(),
                required_role: None,
            }],
        }];
        core.doc_configs.insert(config_key(SOURCE), config);
        let task = make_default_task();
        let body = doc_format::encode_to_msgpack(&serde_json::json!({"status": "draft"}));
        let inserted = core.execute_point_insert(PointInsertParams {
            task: &task,
            tid: TID,
            collection: SOURCE,
            document_id: "s1",
            surrogate: Surrogate(71),
            value: &body,
            if_absent: false,
            returning: None,
            rls_filters: &[],
            resolved_sum_targets: &[],
            deferred_sum_targets: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
        });
        assert_eq!(inserted.status, Status::Ok);

        let set_status = |core: &mut CoreLoop, status: &str| {
            let value = nodedb_types::json_to_msgpack(&serde_json::json!(status)).expect("encode");
            let updates = vec![("status".to_string(), UpdateValue::Literal(value))];
            core.execute_point_update(
                &task,
                PointUpdateParams {
                    tid: TID,
                    collection: SOURCE,
                    document_id: "s1",
                    surrogate: Some(Surrogate(71)),
                    updates: &updates,
                    returning: None,
                    rls_filters: &[],
                    rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
                    resolved_sum_targets: &[],
                    declared_primary_key: None,
                    valid_time: Default::default(),
                },
            )
            .status
        };
        assert_eq!(
            set_status(&mut core, "closed"),
            Status::Error,
            "draft -> closed is not a declared transition"
        );
        assert_eq!(
            set_status(&mut core, "active"),
            Status::Ok,
            "draft -> active is declared"
        );
    }

    #[test]
    fn point_update_matched_nothing_with_returning_answers_empty_rows_payload() {
        use nodedb_physical::physical_plan::{ReturningColumns, ReturningItem, ReturningSpec};

        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        let task = make_default_task();
        let returning = ReturningSpec {
            columns: ReturningColumns::Named(vec![
                ReturningItem::Column {
                    name: "id".into(),
                    alias: None,
                },
                ReturningItem::Column {
                    name: "n".into(),
                    alias: None,
                },
            ]),
            precommit: None,
        };
        let updates = vec![("n".to_string(), UpdateValue::Literal(Vec::new()))];

        for surrogate in [None, Some(Surrogate(999))] {
            let response = core.execute_point_update(
                &task,
                PointUpdateParams {
                    tid: TID,
                    collection: SOURCE,
                    document_id: "missing",
                    surrogate,
                    updates: &updates,
                    returning: Some(&returning),
                    rls_filters: &[],
                    rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
                    resolved_sum_targets: &[],
                    declared_primary_key: None,
                    valid_time: Default::default(),
                },
            );
            assert_eq!(response.status, Status::Ok, "{response:?}");
            let reply: crate::data::executor::response_codec::ReturningRowsReply =
                zerompk::from_msgpack(response.payload.as_bytes()).expect("RowsPayload");
            assert_eq!(reply.columns, ["id", "n"]);
            assert!(reply.rows.is_empty());
        }

        let plain = core.execute_point_update(
            &task,
            PointUpdateParams {
                tid: TID,
                collection: SOURCE,
                document_id: "missing",
                surrogate: None,
                updates: &updates,
                returning: None,
                rls_filters: &[],
                rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
                resolved_sum_targets: &[],
                declared_primary_key: None,
                valid_time: Default::default(),
            },
        );
        assert_eq!(plain.status, Status::Ok, "{plain:?}");
        let affected: std::collections::HashMap<String, i64> =
            zerompk::from_msgpack(plain.payload.as_bytes()).expect("affected map");
        assert_eq!(affected.get("affected"), Some(&0));
    }
}
