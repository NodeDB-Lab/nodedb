// SPDX-License-Identifier: BUSL-1.1

//! Fold a transaction's staging overlay into a base columnar scan result, so
//! an in-transaction columnar `SELECT` observes the transaction's own
//! uncommitted `ColumnarOp::Insert` rows (read-your-own-writes).
//!
//! Row identity is the encoded primary key ([`super::columnar_keys`]). A
//! collection with no primary key matches by the surrogate carried beside
//! each scanned row, and a base row with no recorded surrogate is left
//! untouched there.
//!
//! Columnar has no delete/rollback/aggregate hazard for this merge (unlike
//! Timeseries, which is out of scope for this unit): a staged put/tombstone
//! either replaces or removes exactly one row, and the WHERE predicate is
//! re-evaluated on the staged body exactly like
//! [`super::merge::merge_overlay_into_scan`] does for Document.

use std::collections::HashSet;

use nodedb_columnar::pk_index::encode_pk;
use nodedb_types::Surrogate;
use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::value::Value;

use super::columnar_keys::{BaseRowView, StagedColumnarKeys};
use crate::bridge::expr_eval::ComputedColumn;
use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_read::convert::row_to_projected_value;
use crate::data::executor::handlers::columnar_read::filter::row_matches_filters_and_policy;
use crate::data::executor::handlers::columnar_row_key::ColumnarKeyColumns;
use crate::data::executor::handlers::transaction::overlay::Staged;
use crate::types::{DatabaseId, TenantId, TxnId};

/// One matched columnar row: its cross-engine surrogate (when known), the
/// decoded schema-ordered column values, and the already-projected response
/// object (`Value::Object`). Shared shape between the base scan
/// (`execute_columnar_scan`), the predicate DML row read, and this overlay
/// merge.
pub(in crate::data::executor) type ColumnarMatchedRow = (Option<Surrogate>, Vec<Value>, Value);

/// Inputs for [`CoreLoop::merge_overlay_into_columnar_scan`].
pub(in crate::data::executor) struct ColumnarOverlayMergeParams<'a> {
    pub txn_id: TxnId,
    pub coll_key: &'a (DatabaseId, TenantId, String),
    pub schema: &'a ColumnarSchema,
    pub projection: &'a [String],
    pub filter_predicates: &'a [ScanFilter],
    /// The caller's decoded read policy. A staged row the policy excludes is
    /// dropped from the result exactly like a base row; empty admits every
    /// row. The predicate DML row read passes an empty slice because its
    /// plan carries a write check, not a read policy.
    pub rls_predicates: &'a [ScanFilter],
    pub computed_cols: &'a [ComputedColumn],
    pub all_versions: bool,
}

/// Decode a staged columnar row body (a `Value::Array` encoded by
/// `stage_columnar_insert` via `nodedb_types::value_to_msgpack`) back into
/// its schema-ordered `Vec<Value>`. Returns `None` for a body that fails to
/// decode or is not an array — defensively treated as "does not match" by
/// callers rather than surfacing a panic.
pub(in crate::data::executor) fn decode_staged_row(body: &[u8]) -> Option<Vec<Value>> {
    match nodedb_types::value_from_msgpack(body) {
        Ok(Value::Array(values)) => Some(values),
        _ => None,
    }
}

impl CoreLoop {
    /// Merge the overlay for `params.txn_id` into `matched` (base columnar
    /// scan rows). Mirrors [`super::merge::merge_overlay_into_scan`]'s
    /// supersede / tombstone / add structure, keyed by encoded primary key
    /// instead of hex doc-id, and producing the columnar row tuple
    /// [`ColumnarMatchedRow`] instead of `(doc_id, body)` pairs. No-op when
    /// the transaction has no overlay entries for this collection.
    pub(in crate::data::executor) fn merge_overlay_into_columnar_scan(
        &self,
        params: ColumnarOverlayMergeParams<'_>,
        matched: &mut Vec<ColumnarMatchedRow>,
    ) -> crate::Result<()> {
        let crs = self.crs_context();
        let ColumnarOverlayMergeParams {
            txn_id,
            coll_key,
            schema,
            projection,
            filter_predicates,
            rls_predicates,
            computed_cols,
            all_versions,
        } = params;

        // Read-your-own-writes refreshes the lease so a long read-only txn
        // never ages out of the overlay reaper.
        self.touch_overlay(txn_id);
        let Some(overlay) = self.txn_overlays.get(&txn_id) else {
            return Ok(());
        };

        let predicate = |row: &[Value]| -> Result<bool, nodedb_query::EvalError> {
            row_matches_filters_and_policy(row, schema, filter_predicates, rls_predicates, &crs)
        };

        let base_visible = overlay.base_visible(coll_key);
        let key_cols = if schema.columns.iter().any(|c| c.primary_key) {
            Some(ColumnarKeyColumns::require(schema, "scan")?)
        } else {
            None
        };

        // When the schema declares a primary key, match base rows and staged
        // rows by encoded PK so committed surrogate sharing or PK-moving
        // updates never clobber or drop distinct sibling rows. Track `seen_slots`
        // for overlay slots already rendered into `matched`.
        let mut seen_slots: HashSet<u32> = HashSet::new();
        let mut first_err: Option<crate::Error> = None;

        if let Some(key_cols) = key_cols {
            let staged_keys = StagedColumnarKeys::read(overlay, coll_key, &key_cols)?;
            matched.retain_mut(|(surrogate, row, obj)| {
                if first_err.is_some() {
                    return true;
                }
                let base_pk = match key_cols.key_of(row, &coll_key.2) {
                    Ok(pk) => encode_pk(&pk),
                    Err(e) => {
                        first_err = Some(e);
                        return true;
                    }
                };
                let (slot, new_row) = match staged_keys.view(&base_pk) {
                    BaseRowView::Kept => return true,
                    BaseRowView::Removed => return false,
                    BaseRowView::Replaced { slot, row } => (slot, row),
                };
                seen_slots.insert(slot);
                match predicate(new_row) {
                    Ok(true) => {}
                    Ok(false) => return false,
                    Err(e) => {
                        first_err = Some(crate::Error::from(e));
                        return true;
                    }
                }
                match row_to_projected_value(
                    new_row,
                    schema,
                    projection,
                    computed_cols,
                    all_versions,
                    &crs,
                ) {
                    Ok(v) => *obj = v,
                    Err(e) => {
                        first_err = Some(e);
                        return true;
                    }
                }
                *surrogate = Some(Surrogate::new(slot));
                *row = new_row.to_vec();
                true
            });
        } else {
            // Keyless fallback: match by surrogate when no PK is declared.
            let mut base_surrogates: HashSet<u32> = HashSet::new();
            matched.retain_mut(|(surrogate, row, obj)| {
                if first_err.is_some() {
                    return true;
                }
                let Some(s) = surrogate else {
                    return base_visible;
                };
                base_surrogates.insert(s.0);
                let staged = match overlay.get(coll_key, s.0) {
                    Ok(staged) => staged,
                    Err(e) => {
                        first_err = Some(e);
                        return true;
                    }
                };
                match staged.as_deref() {
                    Some(Staged::Tombstone) => {
                        seen_slots.insert(s.0);
                        false
                    }
                    Some(Staged::Put(body)) => {
                        seen_slots.insert(s.0);
                        match decode_staged_row(body) {
                            Some(new_row) => {
                                match predicate(&new_row) {
                                    Ok(true) => {}
                                    Ok(false) => return false,
                                    Err(e) => {
                                        first_err = Some(crate::Error::from(e));
                                        return true;
                                    }
                                }
                                match row_to_projected_value(
                                    &new_row,
                                    schema,
                                    projection,
                                    computed_cols,
                                    all_versions,
                                    &crs,
                                ) {
                                    Ok(v) => *obj = v,
                                    Err(e) => {
                                        first_err = Some(e);
                                        return true;
                                    }
                                }
                                *row = new_row;
                                true
                            }
                            None => false,
                        }
                    }
                    None => base_visible,
                }
            });
            seen_slots.extend(base_surrogates);
        }
        if let Some(e) = first_err {
            return Err(e);
        }

        // Overlay additions: staged puts not yet emitted in the retain pass
        // above, appended when the decoded row satisfies the scan's predicate.
        for item in overlay.iter_for_collection(coll_key) {
            let (slot, staged) = item?;
            if seen_slots.contains(&slot) {
                continue;
            }
            let Staged::Put(body) = &*staged else {
                continue;
            };
            let Some(new_row) = decode_staged_row(body) else {
                continue;
            };
            if !predicate(&new_row)? {
                continue;
            }
            let obj = row_to_projected_value(
                &new_row,
                schema,
                projection,
                computed_cols,
                all_versions,
                &crs,
            )?;
            matched.push((Some(Surrogate::new(slot)), new_row, obj));
            seen_slots.insert(slot);
        }
        Ok(())
    }
}
