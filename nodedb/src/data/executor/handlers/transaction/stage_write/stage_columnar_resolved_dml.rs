// SPDX-License-Identifier: BUSL-1.1

//! Statement-time staging for `ColumnarOp::ResolvedUpdate` /
//! `ColumnarOp::ResolvedDelete` — the resolved-row-set form of columnar
//! predicate DML, built only for a collection carrying an RLS write policy.
//!
//! The Control Plane already resolved the predicate to concrete rows and
//! decided the write policy against their exact images while the writing
//! identity was live (`rls_write_check` carries the verdict
//! `DecidedEarlierInRequest`, not a predicate to re-evaluate — see
//! `nodedb-physical`'s `ColumnarOp` doc comments). Staging therefore does no
//! predicate evaluation of its own: it locates each shipped PK in the CURRENT
//! in-transaction view — committed memtable rows folded with this
//! transaction's own staged overlay — by reusing
//! [`CoreLoop::columnar_txn_matching_rows`] with a synthetic filter over
//! exactly the shipped key set (`ColumnarKeyColumns::key_filter`), then
//! records the overlay entry the same way [`super::stage_columnar_dml`]'s
//! predicate staging does.
//!
//! ## Drift check
//!
//! The row set was resolved before this statement reached the Data Plane, so
//! a shipped PK can have vanished from the current in-transaction view by the
//! time staging runs (a sibling statement in this same transaction, or a
//! commit on another connection this transaction's snapshot has not observed
//! yet). If any shipped PK is not found, staging nothing and returning
//! `ErrorCode::OllpRetryRequired` keeps this statement-time check aligned
//! with the same drift check the durable apply
//! (`execute_columnar_resolved_update` / `execute_columnar_resolved_delete`)
//! runs at COMMIT replay — both refuse a shipped-but-vanished row rather than
//! silently dropping it from the affected count.
//!
//! COMMIT resolves the staged post-images and tombstones into the
//! transaction's redo record (`resolve::columnar_image`), with each shipped
//! primary key recorded as the base row it replaces
//! (`stage_columnar_base_key`).

use std::collections::{HashMap, HashSet};

use nodedb_columnar::pk_index::encode_pk;
use nodedb_types::value::Value;
use nodedb_types::{RowIdentity, Surrogate, value_to_pk_string};

use super::stage_columnar_overlay::ColumnarSlotTarget;
use super::stage_returning::StageReturning;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::bitemporal_time::raised_above;
use crate::data::executor::handlers::columnar_row_key::ColumnarKeyColumns;
use crate::data::executor::handlers::columnar_write::coerce_columnar_row;
use crate::data::executor::handlers::columnar_write::system_stamp::stored_stamp;
use crate::data::executor::task::ExecutionTask;
use crate::types::{TenantId, TxnId};

/// The client identity of a resolved columnar row: its shipped primary-key
/// value. The PK is mandatory on the resolved variants, so a value with no
/// primary-key string form is a plan error, never a fallback. A composite
/// key takes the row's surrogate, as `columnar_row_identity` gives it.
fn resolved_pk_identity(
    collection: &str,
    pk: &Value,
    surrogate: u32,
) -> crate::Result<RowIdentity> {
    if matches!(pk, Value::Array(_)) {
        return Ok(RowIdentity::for_surrogate(Surrogate::new(surrogate)));
    }
    value_to_pk_string(pk)
        .map(RowIdentity::from_user_key)
        .ok_or_else(|| crate::Error::PlanError {
            detail: format!(
                "columnar resolved DML on '{collection}': primary key value {pk:?} has no \
                 primary-key string form"
            ),
        })
}

/// Routing identity + payload for a staged columnar `ResolvedUpdate`.
pub(in crate::data::executor) struct StageColumnarResolvedUpdateParams<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub txn_id: TxnId,
    pub collection: &'a str,
    /// `(primary key, full post-image)` for each row the Control Plane
    /// resolved and the write policy admitted.
    pub rows: &'a [(Value, Vec<Value>)],
    /// The live `sys_from` of each shipped row when the Control Plane read it.
    /// Empty when the write names no versions to hold.
    pub expected_versions: &'a [i64],
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    pub returning: Option<StageReturning<'a>>,
}

/// Routing identity + payload for a staged columnar `ResolvedDelete`.
pub(in crate::data::executor) struct StageColumnarResolvedDeleteParams<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub txn_id: TxnId,
    pub collection: &'a str,
    pub pks: &'a [Value],
    /// The live `sys_from` of each shipped row when the Control Plane read it.
    /// Empty when the write names no versions to hold.
    pub expected_versions: &'a [i64],
    pub returning: Option<StageReturning<'a>>,
}

impl CoreLoop {
    /// Hold a staged resolved write to the row versions its Control Plane
    /// resolve read. A write that names none (a write inside a transaction
    /// block, a sync frame) holds no version. A row another write changed
    /// since the resolve answers `OllpRetryRequired`, so the caller resolves
    /// again against the newer row.
    fn staged_row_versions_hold<'a>(
        &self,
        coll_key: &(nodedb_types::DatabaseId, TenantId, String),
        pks: impl ExactSizeIterator<Item = &'a Value>,
        expected_versions: &[i64],
        op_name: &str,
    ) -> Result<(), ErrorCode> {
        if expected_versions.is_empty() {
            return Ok(());
        }
        let Some(engine) = self.columnar_engines.get(coll_key) else {
            return Err(ErrorCode::OllpRetryRequired);
        };
        crate::data::executor::handlers::columnar_resolved_mutation::check_resolved_drift(
            engine,
            pks,
            Some(expected_versions),
            op_name,
        )
    }
}

impl CoreLoop {
    /// Stage a columnar `ResolvedUpdate`: locate each shipped PK in the
    /// current BASE ∪ OVERLAY view and record its post-image as a staged
    /// `Put`, keyed by the surrogate that view resolves the PK to. Returns
    /// `{"affected": N}` in the same shape `execute_columnar_resolved_update`
    /// returns for the autocommit path.
    pub(in crate::data::executor) fn stage_columnar_resolved_update(
        &mut self,
        params: StageColumnarResolvedUpdateParams<'_>,
    ) -> Response {
        let StageColumnarResolvedUpdateParams {
            task,
            tid,
            txn_id,
            collection,
            rows,
            expected_versions,
            rls_write_check,
            returning,
        } = params;

        if rows.is_empty() {
            return self.stage_columnar_dml_outcome(task, 0, returning, None, &[]);
        }

        let coll_key = (
            task.request.database_id,
            TenantId::new(tid),
            collection.to_string(),
        );
        if self.is_empty_registered_columnar(&coll_key) {
            return self.response_error(task, ErrorCode::OllpRetryRequired);
        }

        let schema = match self.columnar_engine_schema(task, tid, txn_id, collection) {
            Ok(s) => s,
            Err(resp) => return resp,
        };
        let key_columns = match ColumnarKeyColumns::require(&schema, "UPDATE") {
            Ok(cols) => cols,
            Err(e) => return self.response_error(task, e),
        };
        if let Err(code) = self.staged_row_versions_hold(
            &coll_key,
            rows.iter().map(|(pk, _)| pk),
            expected_versions,
            "UPDATE",
        ) {
            return self.response_error(task, code);
        }

        let shipped_pks: Vec<Value> = rows.iter().map(|(pk, _)| pk.clone()).collect();
        let filter = match key_columns.key_filter(&schema, &shipped_pks, collection) {
            Ok(filter) => filter,
            Err(e) => return self.response_error(task, e),
        };
        let matched = match self.columnar_txn_matched_by_pk(task, tid, txn_id, collection, filter) {
            Ok(m) => m,
            Err(resp) => return resp,
        };

        // Drift check BEFORE staging anything: every shipped PK must resolve
        // to a surrogate in the current in-transaction view.
        let mut by_pk: HashMap<Vec<u8>, u32> = HashMap::with_capacity(matched.len());
        // The `_ts_system` of each key's current version, which a new
        // version's stamp rises above.
        let mut current_stamps: HashMap<Vec<u8>, i64> = HashMap::new();
        for (surrogate, row) in &matched {
            let key = match key_columns.key_of(row, collection) {
                Ok(key) => encode_pk(&key),
                Err(e) => return self.response_error(task, e),
            };
            if let Some(stamp) = stored_stamp(&schema, row) {
                current_stamps.insert(key.clone(), stamp);
            }
            by_pk.insert(key, *surrogate);
        }
        let mut resolved: Vec<(u32, Value, Vec<u8>, Vec<Value>)> = Vec::with_capacity(rows.len());
        for (pk, new_row) in rows {
            let pk_bytes = encode_pk(pk);
            let Some(matched_surrogate) = by_pk.get(&pk_bytes).copied() else {
                return self.response_error(task, ErrorCode::OllpRetryRequired);
            };
            resolved.push((matched_surrogate, pk.clone(), pk_bytes, new_row.clone()));
        }

        // A bitemporal row's new version takes the statement's system time,
        // raised above the version it supersedes, never the shipped image's.
        if let Some(ts_idx) = schema.ts_system_idx() {
            let base = self.columnar_system_ordinal(None, 0);
            for (_, _, pk_bytes, new_row) in &mut resolved {
                let current = current_stamps.get(pk_bytes).copied();
                let stamp = raised_above(base, current);
                self.observe_bitemporal_ordinal(stamp);
                if let Some(cell) = new_row.get_mut(ts_idx) {
                    *cell = Value::Integer(stamp);
                }
            }
        }

        // Every shipped post-image meets the declared column rule before the
        // policy decides it and before the first put stages, as the durable
        // apply does.
        for (_, _, _, new_row) in &mut resolved {
            if let Err(e) = coerce_columnar_row(&schema, new_row) {
                return self.response_error(task, e);
            }
        }

        // Every row is held to the row image limit before the first stages.
        for (_, _, _, row) in &resolved {
            if let Err(e) = crate::data::executor::row_image_native::check_columnar_row(
                collection, &schema, row,
            ) {
                return self.response_error(task, e);
            }
        }
        // The gate stays on every write path even though `DecidedEarlierInRequest`
        // makes this a no-op — mirrors `execute_columnar_resolved_update`.
        if let Err(response) = self.stage_admit_columnar_rows(
            task,
            rls_write_check,
            resolved.iter().map(|(_, _, _, row)| row.as_slice()),
            &schema,
            tid,
            collection,
        ) {
            return response;
        }
        for (_, _, _, row) in &resolved {
            if let Err(e) = self.check_columnar_constraints(
                task.request.database_id.as_u64(),
                tid,
                collection,
                &schema,
                row,
            ) {
                return self.response_error(task, e);
            }
        }

        let affected = resolved.len();
        let mut overlay_idx = match self.columnar_overlay_index(txn_id, &coll_key, &schema) {
            Ok(idx) => idx,
            Err(e) => return self.response_error(task, e),
        };
        let mut claimed = HashSet::with_capacity(affected);
        let post_images: Vec<Vec<Value>> = if returning.is_some() {
            resolved.iter().map(|(_, _, _, r)| r.clone()).collect()
        } else {
            Vec::new()
        };
        for (matched_surrogate, pk, pk_bytes, new_row) in resolved {
            let (slot, wal_surrogate) = match self.resolve_and_note_columnar_slot(
                txn_id,
                &coll_key,
                &mut overlay_idx,
                &mut claimed,
                ColumnarSlotTarget {
                    pk: &pk,
                    pk_bytes: &pk_bytes,
                    candidate_surrogate: matched_surrogate,
                },
            ) {
                Ok(res) => res,
                Err(e) => return self.response_error(task, e),
            };
            let identity = match resolved_pk_identity(collection, &pk, slot) {
                Ok(identity) => identity,
                Err(e) => return self.response_error(task, e),
            };
            let body = match nodedb_types::value_to_msgpack(&Value::Array(new_row)) {
                Ok(b) => b,
                Err(e) => {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("columnar resolved update: row encode failed: {e}"),
                        },
                    );
                }
            };
            if let Err(e) = self.stage_columnar_put_resolved(
                txn_id,
                &coll_key,
                slot,
                wal_surrogate,
                &identity,
                body,
            ) {
                return self.response_error(task, e);
            }
        }

        self.stage_columnar_dml_outcome(task, affected, returning, Some(&schema), &post_images)
    }

    /// Stage a columnar `ResolvedDelete`: locate each shipped PK in the
    /// current BASE ∪ OVERLAY view and tombstone the surrogate it resolves
    /// to. Returns `{"affected": N}` or `StagedReturningReply` when
    /// `returning` is `Some`.
    ///
    /// Does not carry `rls_write_check`: a delete has no post-image to
    /// decide, and the Control Plane already decided the pre-image while
    /// resolving the row set — nothing here re-evaluates the policy.
    pub(in crate::data::executor) fn stage_columnar_resolved_delete(
        &mut self,
        params: StageColumnarResolvedDeleteParams<'_>,
    ) -> Response {
        let StageColumnarResolvedDeleteParams {
            task,
            tid,
            txn_id,
            collection,
            pks,
            expected_versions,
            returning,
        } = params;

        if pks.is_empty() {
            return self.stage_columnar_dml_outcome(task, 0, returning, None, &[]);
        }

        let coll_key = (
            task.request.database_id,
            TenantId::new(tid),
            collection.to_string(),
        );
        if self.is_empty_registered_columnar(&coll_key) {
            return self.response_error(task, ErrorCode::OllpRetryRequired);
        }

        let schema = match self.columnar_engine_schema(task, tid, txn_id, collection) {
            Ok(s) => s,
            Err(resp) => return resp,
        };
        let key_columns = match ColumnarKeyColumns::require(&schema, "DELETE") {
            Ok(cols) => cols,
            Err(e) => return self.response_error(task, e),
        };
        if let Err(code) =
            self.staged_row_versions_hold(&coll_key, pks.iter(), expected_versions, "DELETE")
        {
            return self.response_error(task, code);
        }

        let filter = match key_columns.key_filter(&schema, pks, collection) {
            Ok(filter) => filter,
            Err(e) => return self.response_error(task, e),
        };
        let matched = match self.columnar_txn_matched_by_pk(task, tid, txn_id, collection, filter) {
            Ok(m) => m,
            Err(resp) => return resp,
        };

        let mut by_pk: HashMap<Vec<u8>, (u32, Vec<Value>)> = HashMap::with_capacity(matched.len());
        for (surrogate, row) in matched {
            let pk_bytes = match key_columns.key_of(&row, collection) {
                Ok(key) => encode_pk(&key),
                Err(e) => return self.response_error(task, e),
            };
            by_pk.insert(pk_bytes, (surrogate, row));
        }

        // Drift check BEFORE tombstoning anything: every shipped PK must
        // resolve to a surrogate in the current in-transaction view.
        let mut resolved: Vec<(u32, Value, Vec<u8>)> = Vec::with_capacity(pks.len());
        let mut pre_images: Vec<Vec<Value>> = if returning.is_some() {
            Vec::with_capacity(pks.len())
        } else {
            Vec::new()
        };
        for pk in pks {
            let pk_bytes = encode_pk(pk);
            let Some((matched_surrogate, row)) = by_pk.remove(&pk_bytes) else {
                return self.response_error(task, ErrorCode::OllpRetryRequired);
            };
            resolved.push((matched_surrogate, pk.clone(), pk_bytes));
            if returning.is_some() {
                pre_images.push(row);
            }
        }

        let affected = resolved.len();
        let mut overlay_idx = match self.columnar_overlay_index(txn_id, &coll_key, &schema) {
            Ok(idx) => idx,
            Err(e) => return self.response_error(task, e),
        };
        let mut claimed = HashSet::with_capacity(affected);
        for (matched_surrogate, pk, pk_bytes) in resolved {
            let (slot, wal_surrogate) = match self.resolve_and_note_columnar_slot(
                txn_id,
                &coll_key,
                &mut overlay_idx,
                &mut claimed,
                ColumnarSlotTarget {
                    pk: &pk,
                    pk_bytes: &pk_bytes,
                    candidate_surrogate: matched_surrogate,
                },
            ) {
                Ok(res) => res,
                Err(e) => return self.response_error(task, e),
            };
            let identity = match resolved_pk_identity(collection, &pk, slot) {
                Ok(identity) => identity,
                Err(e) => return self.response_error(task, e),
            };
            if let Err(e) = self.stage_columnar_tombstone_resolved(
                txn_id,
                &coll_key,
                slot,
                wal_surrogate,
                &identity,
            ) {
                return self.response_error(task, e);
            }
        }

        self.stage_columnar_dml_outcome(task, affected, returning, Some(&schema), &pre_images)
    }

    /// Resolve the CURRENT in-transaction view (BASE ∪ OVERLAY, via
    /// [`Self::columnar_txn_matching_rows`]) restricted to the rows `filter`
    /// names: the [`ColumnarKeyColumns::key_filter`] of exactly the shipped
    /// key set. Shared by the resolved-update and resolved-delete staging
    /// paths above.
    fn columnar_txn_matched_by_pk(
        &self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        collection: &str,
        filter: ScanFilter,
    ) -> Result<Vec<(u32, Vec<Value>)>, Response> {
        let filter_bytes = match zerompk::to_msgpack_vec(&vec![filter]) {
            Ok(b) => b,
            Err(e) => {
                return Err(self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("columnar resolved DML: filter encode failed: {e}"),
                    },
                ));
            }
        };
        // A resolved row set names rows by primary key: each key's current
        // row with the staged writes on top.
        self.columnar_txn_matching_rows(task, tid, txn_id, collection, &filter_bytes, None)
    }
}
