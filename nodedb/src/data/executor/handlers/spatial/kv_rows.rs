// SPDX-License-Identifier: BUSL-1.1

//! The rows a spatial read refines in a KV collection.
//!
//! The KV engine holds the current rows and their system-time history. A row
//! is identified by its user key and carries the surrogate the engine stores
//! beside it. The key text is never read as a surrogate.

use nodedb_types::{Surrogate, SystemTimeScope};

use super::cut_rows::{SpatialRow, SpatialRowRead};
use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::scan_budget::RowBudget;
use crate::data::executor::handlers::transaction::overlay::KvBaseRow;
use crate::data::executor::kv_row_shape::kv_row_to_doc_with_shape;
use crate::engine::kv::KvVersionedScan;
use crate::types::{DatabaseId, TenantId, TxnId};

impl CoreLoop {
    /// Whether a spatial read of `collection` takes its rows from the KV
    /// engine. A collection with no committed write on this core has no
    /// table yet, so the writes `overlay_txn` staged also answer this.
    pub(super) fn spatial_reads_kv(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        overlay_txn: Option<TxnId>,
    ) -> bool {
        if self.is_timeseries_collection(database_id, tid, collection) {
            return false;
        }
        if self.is_kv_collection(database_id, tid, collection) {
            return true;
        }
        let coll_key = (
            DatabaseId::new(database_id),
            TenantId::new(tid),
            collection.to_string(),
        );
        overlay_txn
            .and_then(|txn_id| self.txn_overlays.get(&txn_id))
            .is_some_and(|overlay| overlay.holds_key_value(&coll_key))
    }

    /// The KV rows visible at `read.at`, with the staged writes of
    /// `read.overlay_txn` folded in, shaped as a KV scan shapes them.
    ///
    /// A staged put replaces its base row and keeps that row's surrogate. A
    /// staged insert has no stored surrogate yet, so it carries none.
    pub(super) fn spatial_kv_rows(
        &self,
        read: &SpatialRowRead<'_>,
    ) -> crate::Result<Vec<SpatialRow>> {
        let SpatialRowRead {
            database_id,
            tid,
            collection,
            budget_bytes,
            at,
            overlay_txn,
            deadline,
        } = *read;
        let shape = self.kv_row_shape_of(database_id, tid, collection);
        let coll_key = (
            DatabaseId::new(database_id),
            TenantId::new(tid),
            collection.to_string(),
        );
        let mut view = overlay_txn.and_then(|txn_id| self.kv_overlay_view(txn_id, &coll_key));
        let mut budget = RowBudget::new(budget_bytes);
        let mut rows = Vec::new();
        let mut keep =
            |key: &[u8], value: &[u8], surrogate: Option<Surrogate>| -> crate::Result<()> {
                if deadline.expired() {
                    return Err(crate::Error::DataPlane(ErrorCode::DeadlineExceeded));
                }
                let (id, body) = kv_row_to_doc_with_shape(key, value, shape.as_shape())?;
                budget
                    .charge_row(&id, &body)
                    .map_err(crate::Error::DataPlane)?;
                rows.push(SpatialRow::user_keyed(id, surrogate, body));
                Ok(())
            };

        // An ordinal cut, with no cap left to wait for.
        let system_time = at.map_or(SystemTimeScope::Current, |ordinal| {
            SystemTimeScope::Pinned {
                ordinal,
                cut_marker: 0,
            }
        });
        self.kv_engine.scan_at_visit(
            KvVersionedScan {
                database_id,
                tenant_id: tid,
                collection,
                cursor: &[],
                count: usize::MAX,
                now_ms: self.kv_read_now_ms(),
                match_pattern: None,
                surrogate_ceiling: None,
                system_time,
            },
            |row| -> crate::Result<bool> {
                let surrogate = Some(row.surrogate).filter(|s| s.as_u32() != 0);
                match view.as_mut() {
                    None => keep(row.key, row.value, surrogate)?,
                    Some(view) => match view.resolve_base(row.key)? {
                        KvBaseRow::Hidden => {}
                        KvBaseRow::Base => keep(row.key, row.value, surrogate)?,
                        KvBaseRow::Staged(staged) => keep(row.key, &staged, surrogate)?,
                    },
                }
                Ok(true)
            },
        )?;
        if let Some(view) = view {
            view.for_each_addition(|key, value| -> crate::Result<bool> {
                keep(&key, &value, None)?;
                Ok(true)
            })?;
        }
        Ok(rows)
    }
}

#[cfg(test)]
#[path = "kv_rows_tests.rs"]
mod tests;
