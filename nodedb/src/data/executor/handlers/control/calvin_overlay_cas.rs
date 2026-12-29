// SPDX-License-Identifier: BUSL-1.1

//! Compare-and-swap (`expected_version`) staging helper shared by Calvin
//! overlay staging and explicit transaction blocks (`#767`).

use nodedb_types::{RowIdentity, StorageKey};

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::stage_write::StageCtx;
use crate::data::executor::task::ExecutionTask;
use crate::types::TxnId;

pub(in crate::data::executor) struct PointPutIfVersionParams<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub txn_id: TxnId,
    pub collection: &'a str,
    pub document_id: &'a str,
    pub value: &'a [u8],
    pub surrogate: nodedb_types::Surrogate,
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    pub valid_time: nodedb_physical::physical_plan::ValidTimeChange,
    pub expected_version: u64,
}

impl CoreLoop {
    /// Stage a `DocumentOp::PointPut` guarded by `expected_version`.
    ///
    /// Reads the row's current `sys_from` version from committed storage
    /// (falling back cleanly to zero rows affected when the row is absent or
    /// its version no longer matches `expected_version`), instead of failing
    /// with `ErrorCode::Unsupported` (`NDB-1202`).
    pub(in crate::data::executor) fn stage_point_put_if_version(
        &mut self,
        params: PointPutIfVersionParams<'_>,
    ) -> Response {
        let PointPutIfVersionParams {
            task,
            tid,
            txn_id,
            collection,
            document_id,
            value,
            surrogate,
            rls_write_check,
            valid_time,
            expected_version,
        } = params;
        let database_id = task.request.database_id.as_u64();
        let coll_key = (
            task.request.database_id,
            crate::types::TenantId::new(tid),
            collection.to_string(),
        );
        // Respect prior staged mutations inside the same transaction or
        // multi-op Calvin batch: a staged delete removes the row, and a staged
        // put has already superseded the committed `sys_from` version (with no
        // committed `sys_from` assigned yet), so neither can match
        // `expected_version`.
        if let Some(overlay) = self.txn_overlays.get(&txn_id) {
            let staged = match overlay.get(&coll_key, surrogate.as_u32()) {
                Ok(staged) => staged,
                Err(e) => return self.response_error(task, ErrorCode::from(e)),
            };
            if staged.is_some() {
                return match crate::data::executor::response_codec::encode_count("affected", 0) {
                    Ok(bytes) => self.response_with_payload(task, bytes),
                    Err(e) => self.response_error(task, ErrorCode::from(e)),
                };
            }
        }
        let storage_key = StorageKey::for_surrogate(surrogate);
        let current = match self.sparse.versioned_get_current_with_sys_from(
            database_id,
            tid,
            collection,
            &storage_key,
        ) {
            Ok(cur) => cur,
            Err(e) => return self.response_error(task, ErrorCode::from(e)),
        };
        let matched = matches!(
            current,
            Some((sys_from, _)) if sys_from >= 0 && (sys_from as u64) == expected_version
        );
        if !matched {
            return match crate::data::executor::response_codec::encode_count("affected", 0) {
                Ok(bytes) => self.response_with_payload(task, bytes),
                Err(e) => self.response_error(task, ErrorCode::from(e)),
            };
        }
        let ctx = StageCtx::new(
            task,
            tid,
            txn_id,
            collection,
            RowIdentity::from_user_key(document_id),
            surrogate,
        );
        self.stage_point_put(&ctx, value, rls_write_check, valid_time)
    }

    /// Discard the synthetic-`TxnId` overlay entries staged for
    /// `(epoch, position, vshard)`, if any -- `txn_overlays` (Document /
    /// KV), `graph_txn_overlays` (GRAPH edge/label ops route into their
    /// own parallel overlay, same as a session transaction's
    /// `execute_stage_graph`), and `array_txn_overlays` (ARRAY cell ops,
    /// same as `execute_stage_array`). Called from both
    /// [`CoreLoop::install_calvin_redo`] and [`CoreLoop::execute_calvin_drop`]
    /// so neither overlay outlives the `commit_pending` entry it shadows.
    /// Idempotent: a missing key (already removed, or the id derivation
    /// itself failing) is a no-op — the same shape as the `commit_pending`
    /// removal it accompanies.
    ///
    /// Runs the same teardown as `MetaOp::DropTxnOverlay`
    /// (`drop_overlay_entry`), so the `active_txn_overlays` gauge stays exact.
    /// A spill directory the teardown cannot remove is returned.
    pub(in crate::data::executor) fn drop_calvin_synthetic_overlay(
        &mut self,
        epoch: u64,
        position: u32,
        vshard: u32,
    ) -> crate::Result<()> {
        if let Ok(synthetic_txn_id) =
            super::calvin_txn_id::calvin_synthetic_txn_id(epoch, position, vshard)
        {
            // The shared teardown also drops a columnar engine staging
            // auto-created that the install left empty.
            self.drop_overlay_entry(synthetic_txn_id)?;
        }
        Ok(())
    }
}

/// The `{"affected": n}` reply of a Calvin bulk stage.
pub(super) fn affected_reply(affected: usize) -> crate::Result<Vec<u8>> {
    crate::data::executor::response_codec::encode_count("affected", affected)
}

/// The row count a staged point write replied with.
pub(super) fn staged_affected(payload: &[u8]) -> Result<usize, ErrorCode> {
    nodedb_query::msgpack_scan::extract_field(payload, 0, "affected")
        .and_then(|(start, _)| nodedb_query::msgpack_scan::reader::read_i64(payload, start))
        .and_then(|count| usize::try_from(count).ok())
        .ok_or_else(|| ErrorCode::Internal {
            detail: "a staged vector row replied without an affected count".into(),
        })
}
