// SPDX-License-Identifier: BUSL-1.1

//! The row read of a KV scan. Each base row is overlay-merged, shaped and
//! filtered while the engine reads it, and the read stops at `keep` kept rows.
//!
//! The memory budget bounds the bytes of the kept rows, not of the rows read.
//! It applies only to a read with no row bound, `keep == usize::MAX`. A read
//! with a row bound holds at most `keep` rows.
//!
//! An early stop stays correct with a transaction overlay. Each base row is
//! resolved against the overlay before the filter sees it, so a staged delete
//! or a staged put that fails the filter never counts toward `keep`. A read
//! that stops early already holds `keep` rows of the answer, so it skips the
//! staged additions. A read that does not stop early visited every base row,
//! so its seen set is complete, and it runs the additions as the whole-result
//! merge does.

use nodedb_crs::CrsContext;
use nodedb_types::{Surrogate, SystemTimeScope};

use super::scan::eq_index_probe;
use super::scan_versioned::with_ts_system;
use crate::bridge::envelope::ErrorCode;
use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::deadline::DeadlineCheck;
use crate::data::executor::handlers::scan_budget::RowBudget;
use crate::data::executor::handlers::transaction::overlay::KvBaseRow;
use crate::data::executor::kv_row_shape::{OwnedKvRowShape, kv_row_to_doc_with_shape};
use crate::engine::kv::scan::matches_pattern_pub;
use crate::engine::kv::{KvScanParams, KvVersionedScan};
use crate::types::{DatabaseId, TenantId, TxnId};

/// Inputs of [`CoreLoop::kv_scan_read`].
pub(super) struct KvScanRead<'a> {
    pub did: u64,
    pub tid: u64,
    pub collection: &'a str,
    pub cursor: &'a [u8],
    /// The number of kept rows the read stops at. `usize::MAX` keeps every
    /// matching row.
    pub keep: usize,
    pub now_ms: u64,
    pub match_pattern: Option<&'a str>,
    pub rls: &'a [ScanFilter],
    pub filters: &'a [ScanFilter],
    pub surrogate_ceiling: Option<u32>,
    pub system_time: SystemTimeScope,
    /// The transaction whose staged writes the read folds in.
    pub overlay_txn: Option<TxnId>,
    pub extras: KeptExtras,
    /// The read is one page of a client's cursor walk, and writes can run
    /// between two pages. It can keep more than `keep` rows.
    pub cursor_walk: bool,
    /// `QueryTuning::max_scan_result_bytes`. `0` disables the bound.
    pub budget_bytes: usize,
    pub deadline: &'a DeadlineCheck,
}

/// What a KV scan read keeps of each row beside its document.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum KeptExtras {
    None,
    /// The key text, for a sync envelope answer.
    Keys,
    /// The surrogate, for a bitmap.
    Surrogates,
}

/// The rows a KV scan read keeps, in read order.
pub(super) struct KeptRows {
    /// Each kept row as a MessagePack document.
    pub rows: Vec<Vec<u8>>,
    /// Each kept row's key text, in step with `rows`. Empty unless the read
    /// asked for keys.
    pub keys: Vec<String>,
    /// The surrogate of each kept row version, in step with `rows`. `None`
    /// for a row bound to none. Empty unless the read asked for surrogates.
    pub surrogates: Vec<Option<Surrogate>>,
    /// Engine cursor for the next page, empty when the scan reached the end.
    pub next_cursor: Vec<u8>,
}

/// The filter and the bound every row offered to the read passes through.
struct RowSink<'a> {
    rls: &'a [ScanFilter],
    filters: &'a [ScanFilter],
    crs: &'a CrsContext<'static>,
    shape: OwnedKvRowShape,
    keep: usize,
    /// The kept-byte bound. A limit of `0` means none.
    budget: RowBudget,
    extras: KeptExtras,
    deadline: &'a DeadlineCheck,
    out: KeptRows,
}

impl RowSink<'_> {
    /// Shape `(key, value)`, stamp `sys_from` when given, and keep the row
    /// when it passes RLS (fail-closed) and WHERE filters. Returns whether
    /// the row is kept.
    fn offer(
        &mut self,
        key: &[u8],
        value: &[u8],
        sys_from: Option<i64>,
        surrogate: Option<Surrogate>,
    ) -> Result<bool, ErrorCode> {
        if self.deadline.expired() {
            return Err(ErrorCode::DeadlineExceeded);
        }
        let (key_str, mut doc) = kv_row_to_doc_with_shape(key, value, self.shape.as_shape())?;
        // An all-versions row carries the millisecond of the write that set
        // it, and a filter can name that column.
        if let Some(sys_from) = sys_from {
            doc = with_ts_system(&doc, sys_from)?;
        }
        if !ScanFilter::rls_then_where_binary(self.rls, self.filters, &doc, self.crs)? {
            return Ok(false);
        }
        self.budget.charge(key.len().saturating_add(value.len()))?;
        if self.extras == KeptExtras::Surrogates {
            self.out.surrogates.push(surrogate);
        }
        if self.extras == KeptExtras::Keys {
            // Sync envelope snapshots keep the canonical {key, value} shape
            // expected by downstream row decoders.
            let plain = if self.shape.is_default() {
                doc
            } else {
                let mut plain = nodedb_query::msgpack_scan::kv_row_msgpack(&key_str, value)
                    .map_err(crate::Error::from)?;
                if let Some(sys_from) = sys_from {
                    plain = with_ts_system(&plain, sys_from)?;
                }
                plain
            };
            self.out.keys.push(key_str);
            self.out.rows.push(plain);
        } else {
            self.out.rows.push(doc);
        }
        Ok(true)
    }

    fn full(&self) -> bool {
        self.out.rows.len() >= self.keep
    }
}

/// `surrogate`, unless it is the reserved zero of a row bound to none.
fn bound(surrogate: Surrogate) -> Option<Surrogate> {
    Some(surrogate).filter(|s| *s != Surrogate::ZERO)
}

impl CoreLoop {
    /// Read the rows of a KV scan: base rows at `read.system_time`, merged
    /// with the staged writes of `read.overlay_txn`, filtered by
    /// `read.filters`, up to `read.keep` kept rows.
    ///
    /// A kept-row total over the budget on a read with no row bound is
    /// `ResourcesExhausted`, raised the moment the total passes it.
    pub(super) fn kv_scan_read(&self, read: KvScanRead<'_>) -> Result<KeptRows, ErrorCode> {
        let KvScanRead {
            did,
            tid,
            collection,
            cursor,
            keep,
            now_ms,
            match_pattern,
            rls,
            filters,
            surrogate_ceiling,
            system_time,
            overlay_txn,
            extras,
            cursor_walk,
            budget_bytes,
            deadline,
        } = read;
        let crs = self.crs_context();
        let shape = self.kv_row_shape_of(did, tid, collection);
        let mut sink = RowSink {
            rls,
            filters,
            crs: &crs,
            shape,
            keep,
            budget: RowBudget::new(if keep == usize::MAX { budget_bytes } else { 0 }),
            extras,
            deadline,
            out: KeptRows {
                rows: Vec::new(),
                keys: Vec::new(),
                surrogates: Vec::new(),
                next_cursor: Vec::new(),
            },
        };
        let coll_key = (
            DatabaseId::new(did),
            TenantId::new(tid),
            collection.to_string(),
        );
        let mut view = overlay_txn.and_then(|txn_id| self.kv_overlay_view(txn_id, &coll_key));

        // One base row: what the transaction sees in its place, then the sink.
        // A staged value replaces the body and keeps the row's surrogate.
        let mut offer_base = |key: &[u8],
                              value: &[u8],
                              sys_from: Option<i64>,
                              surrogate: Surrogate|
         -> Result<bool, ErrorCode> {
            let surrogate = bound(surrogate);
            let Some(view) = view.as_mut() else {
                return sink.offer(key, value, sys_from, surrogate);
            };
            match view.resolve_base(key)? {
                KvBaseRow::Hidden => Ok(false),
                KvBaseRow::Base => sink.offer(key, value, sys_from, surrogate),
                KvBaseRow::Staged(staged) => sink.offer(key, &staged, sys_from, surrogate),
            }
        };

        // A `Current` scan reads the live rows, with index pushdown for one
        // equality conjunct. A past cut or an all-versions scan reads the
        // versions there. The sink checks every predicate on every row.
        let next_cursor = if system_time.is_temporal() {
            let all_versions = system_time.is_all_versions();
            self.kv_engine.scan_at_visit(
                KvVersionedScan {
                    database_id: did,
                    tenant_id: tid,
                    collection,
                    cursor,
                    count: keep,
                    now_ms,
                    match_pattern,
                    surrogate_ceiling,
                    system_time,
                },
                |row| {
                    offer_base(
                        row.key,
                        row.value,
                        all_versions.then_some(row.sys_from),
                        row.surrogate,
                    )
                },
            )?
        } else {
            let probe = eq_index_probe(filters);
            let params = KvScanParams {
                database_id: did,
                tenant_id: tid,
                collection,
                cursor,
                count: keep,
                now_ms,
                match_pattern,
                filter_field: probe.as_ref().map(|(field, _)| *field),
                filter_value: probe.as_ref().map(|(_, key)| key.as_slice()),
                surrogate_ceiling,
            };
            let mut offer =
                |key: &[u8], value: &[u8], surrogate| offer_base(key, value, None, surrogate);
            if cursor_walk {
                self.kv_engine.scan_page_visit(params, offer)?
            } else {
                self.kv_engine.scan_visit(params, &mut offer)?
            }
        };
        sink.out.next_cursor = next_cursor;

        // Staged puts for keys the base read never visited. A full sink
        // already holds the answer, and its seen set is partial.
        if let Some(view) = view
            && !sink.full()
        {
            view.for_each_addition(|key, value| -> Result<bool, ErrorCode> {
                if sink.deadline.expired() {
                    return Err(ErrorCode::DeadlineExceeded);
                }
                if matches_pattern_pub(&key, match_pattern) {
                    let surrogate = if extras == KeptExtras::Surrogates {
                        view.staged_surrogate(&key)?
                    } else {
                        None
                    };
                    sink.offer(&key, &value, None, surrogate)?;
                }
                Ok(!sink.full())
            })?;
        }
        Ok(sink.out)
    }
}
