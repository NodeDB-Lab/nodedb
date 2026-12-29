// SPDX-License-Identifier: BUSL-1.1

//! The pure fold from a write's row images to the signed balance deltas that
//! write owes each materialized-sum target.
//!
//! Deliberately free functions with no `CoreLoop`, no storage handle and no
//! transaction: everything here is arithmetic over two documents and a binding,
//! so the interesting cases — a DELETE subtracting, an UPDATE contributing only
//! its difference, an UPDATE that moves a row from one target to another — are
//! all testable without opening a database.
//!
//! The arithmetic itself lives in
//! [`binding_image_deltas`](crate::query::binding_image_deltas), which the
//! Control Plane calls too when it settles a CROSS-SHARD target's delta at plan
//! time. This module's job is to map the executor's [`RowImages`] onto that one
//! rule, so the two planes cannot total the same write differently.
//!
//! The defect this replaces derived ONE positive delta from ONE document. A
//! total maintained that way only ever grows: a DELETE never subtracted, an
//! UPDATE re-added the row's whole new value on top of its old contribution, and
//! a row whose join key changed kept crediting the target it had left.

use rust_decimal::Decimal;

use nodedb_physical::physical_plan::MaterializedSumBinding;

use crate::data::executor::enforcement::images::RowImages;

/// One signed contribution a write makes to one target row's running total.
///
/// `join_value` is the JOIN-KEY VALUE the source row carries, not a storage
/// key. It identifies which of `EnforcementCtx::resolved_targets`' entries
/// addresses the target row; the surrogate in that entry is the only thing that
/// may be used to read or write it.
#[derive(Debug, PartialEq)]
pub(in crate::data::executor) struct SumDelta {
    /// Value of the source row's join column.
    pub join_value: String,
    /// Signed amount to add to the target's balance column. Negative on the
    /// losing side of a DELETE or a join-key move.
    pub delta: Decimal,
}

/// Fold one binding over a write's row images into the signed deltas it owes.
///
/// The match is exhaustive with no `_` arm, so a new mutation shape cannot fall
/// silently into the INSERT case — which is precisely how a delete came to be
/// accounted as a positive contribution.
///
/// # The join-key move
///
/// An `Update` whose join key CHANGED yields TWO deltas against TWO targets:
/// the old target loses the row's old value, the new target gains its new one.
/// That is why [`RowImages`] needs no `Move` variant — the split is derived
/// here, where the binding names the join column and the comparison means
/// something, rather than being pushed onto every other enforcement.
///
/// A row that carries no join value contributes nothing: it does not
/// participate in the binding at all, so there is no target for it to move
/// value onto. That mirrors the Control-Plane resolution, which skips the same
/// rows rather than failing them.
pub(in crate::data::executor) fn fold_sum_deltas(
    binding: &MaterializedSumBinding,
    images: &RowImages<'_>,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Vec<SumDelta>> {
    let (old, new) = match images {
        RowImages::Insert { new_doc } => (None, Some(*new_doc)),
        RowImages::Delete { old_doc } => (Some(*old_doc), None),
        RowImages::Update { old_doc, new_doc } => (Some(*old_doc), Some(*new_doc)),
    };
    Ok(
        crate::query::binding_image_deltas_value(binding, old, new, crs)?
            .into_iter()
            .map(|entry| SumDelta {
                join_value: entry.join_value,
                delta: entry.delta,
            })
            .collect(),
    )
}

/// Convert a typed `nodedb_types::Value` to `rust_decimal::Decimal`.
pub(in crate::data::executor) fn value_to_decimal(v: &nodedb_types::Value) -> Option<Decimal> {
    crate::query::value_to_decimal(v)
}

/// Convert a JSON value to `rust_decimal::Decimal`.
#[cfg(test)]
pub(in crate::data::executor) fn json_to_decimal(v: &serde_json::Value) -> Option<Decimal> {
    crate::query::json_to_decimal(v)
}

#[cfg(test)]
#[path = "delta_tests.rs"]
mod tests;
