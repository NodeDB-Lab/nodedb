// SPDX-License-Identifier: BUSL-1.1

//! `INTERSECT` / `EXCEPT` merge over msgpack row payloads, comparing rows
//! by their positional canonical identity.

use crate::control::server::payload_merge::{encode_msgpack_array, payload_rows};

use super::row_key::RowComparison;

/// Which filter [`merge_set_op_payloads`] applies to the first payload.
pub(crate) enum SetMergeMode {
    /// Keep rows present in every payload.
    Intersect,
    /// Keep rows of the first payload absent from every later payload.
    Except,
    /// Keep each row `min(count in every payload)` times.
    IntersectAll,
    /// Keep each row of the first payload `count - sum(count in later payloads)`
    /// times, at least zero.
    ExceptAll,
}

/// Merge payloads for INTERSECT or EXCEPT.
///
/// Payload `i` holds the flat row bodies, plain or native, of branch `i`,
/// and `columns[i]` is that branch's output column keys in SELECT-list
/// order. Two rows match only when every position holds an equal value (see
/// `row_key`). The output holds the surviving rows of the first payload,
/// byte for byte and deduplicated by identity, as one msgpack array. The
/// `All` modes keep duplicates by multiplicity instead. No
/// payloads yields an empty array. Branches of different column counts, a
/// payload [`payload_rows`] refuses, or a row that does not decode fail the
/// merge.
pub(crate) fn merge_set_op_payloads(
    payloads: &[Vec<u8>],
    mode: SetMergeMode,
    columns: &[Vec<String>],
) -> crate::Result<Vec<u8>> {
    let compare = RowComparison::for_branches(columns, payloads.len())?;
    let Some((first, others)) = payloads.split_first() else {
        return Ok(encode_msgpack_array(&[]));
    };

    let first_rows = keyed_rows(&compare, 0, first)?;
    if matches!(mode, SetMergeMode::IntersectAll | SetMergeMode::ExceptAll) {
        let mut counts: Vec<std::collections::HashMap<Vec<String>, usize>> = Vec::new();
        for (offset, payload) in others.iter().enumerate() {
            let mut map = std::collections::HashMap::new();
            for (identity, _) in keyed_rows(&compare, offset + 1, payload)? {
                *map.entry(identity).or_insert(0usize) += 1;
            }
            counts.push(map);
        }
        // Per identity, how many first-payload rows may still be kept
        // (`IntersectAll`) or must still be dropped (`ExceptAll`).
        let mut budget: std::collections::HashMap<Vec<String>, usize> =
            std::collections::HashMap::new();
        let kept: Vec<Vec<u8>> = first_rows
            .into_iter()
            .filter(|(identity, _)| {
                let left = budget.entry(identity.clone()).or_insert_with(|| {
                    let per_other = counts.iter().map(|m| m.get(identity).copied().unwrap_or(0));
                    match mode {
                        SetMergeMode::IntersectAll => per_other.min().unwrap_or(usize::MAX),
                        _ => per_other.sum(),
                    }
                });
                match mode {
                    SetMergeMode::IntersectAll => {
                        if *left > 0 {
                            *left -= 1;
                            true
                        } else {
                            false
                        }
                    }
                    _ => {
                        if *left > 0 {
                            *left -= 1;
                            false
                        } else {
                            true
                        }
                    }
                }
            })
            .map(|(_, row)| row)
            .collect();
        return Ok(encode_msgpack_array(&kept));
    }
    let mut other_sets: Vec<std::collections::HashSet<Vec<String>>> = Vec::new();
    for (offset, payload) in others.iter().enumerate() {
        other_sets.push(
            keyed_rows(&compare, offset + 1, payload)?
                .into_iter()
                .map(|(identity, _)| identity)
                .collect(),
        );
    }
    let keep = |identity: &Vec<String>| match mode {
        SetMergeMode::Intersect => other_sets.iter().all(|set| set.contains(identity)),
        SetMergeMode::Except => !other_sets.iter().any(|set| set.contains(identity)),
        SetMergeMode::IntersectAll | SetMergeMode::ExceptAll => false,
    };

    let mut seen = std::collections::HashSet::with_capacity(first_rows.len());
    let unique: Vec<Vec<u8>> = first_rows
        .into_iter()
        .filter(|(identity, _)| keep(identity) && seen.insert(identity.clone()))
        .map(|(_, row)| row)
        .collect();

    Ok(encode_msgpack_array(&unique))
}

/// Each row of branch `branch`'s payload with its identity.
fn keyed_rows(
    compare: &RowComparison<'_>,
    branch: usize,
    payload: &[u8],
) -> crate::Result<Vec<(Vec<String>, Vec<u8>)>> {
    payload_rows(payload)?
        .into_iter()
        .map(|row| Ok((compare.identity(branch, &row)?, row)))
        .collect()
}

#[cfg(test)]
#[path = "intersect_except_tests.rs"]
mod tests;
