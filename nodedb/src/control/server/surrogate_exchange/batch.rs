// SPDX-License-Identifier: BUSL-1.1

//! Splits a run of keys into batches that each fit one RPC frame.
//!
//! A routed assign carries one batch per request. The home leader proposes
//! one batch as one `SurrogateBind` entry. Both travel in one frame, so both
//! split here, against `ASSIGN_SURROGATE_KEY_BUDGET`.

use nodedb_cluster::rpc_codec::ASSIGN_SURROGATE_KEY_OVERHEAD;

/// The bytes `pk` counts against a batch budget.
fn key_cost(pk: &[u8]) -> usize {
    pk.len().saturating_add(ASSIGN_SURROGATE_KEY_OVERHEAD)
}

/// `pks` cut into contiguous batches, in order, each costing at most
/// `budget`.
///
/// A key whose own cost passes `budget` forms a batch alone. An empty `pks`
/// yields no batch.
pub(super) fn key_batches<'s, 'k>(pks: &'s [&'k [u8]], budget: usize) -> Vec<&'s [&'k [u8]]> {
    let mut batches = Vec::new();
    let mut start = 0;
    let mut cost: usize = 0;
    for (at, pk) in pks.iter().enumerate() {
        let next = key_cost(pk);
        if at > start && cost.saturating_add(next) > budget {
            batches.push(&pks[start..at]);
            start = at;
            cost = 0;
        }
        cost = cost.saturating_add(next);
    }
    if start < pks.len() {
        batches.push(&pks[start..]);
    }
    batches
}

#[cfg(test)]
#[path = "batch_tests.rs"]
mod tests;
