// SPDX-License-Identifier: BUSL-1.1

//! `UNION DISTINCT` merge: every row from every payload, deduplicated by
//! positional canonical identity, in encounter order.

use crate::control::server::payload_merge::{encode_msgpack_array, payload_rows};

use super::row_key::RowComparison;

/// Merge multiple row payloads and drop duplicate rows.
///
/// Payload `i` holds the flat row bodies, plain or native, of branch `i`, in
/// a shape [`payload_rows`] reads, and `columns[i]` is that branch's output
/// column keys in SELECT-list order. Two rows are duplicates when their
/// values are equal position by position (see `row_key`). The first row of
/// each identity is kept, byte for byte. Branches of different column
/// counts, a payload [`payload_rows`] refuses, or a row that does not decode
/// fail the merge. The output is one msgpack array of the unique rows in
/// encounter order.
pub(crate) fn dedup_union_payloads(
    payloads: &[Vec<u8>],
    columns: &[Vec<String>],
) -> crate::Result<Vec<u8>> {
    let compare = RowComparison::for_branches(columns, payloads.len())?;
    let mut seen: std::collections::HashSet<Vec<String>> = std::collections::HashSet::new();
    let mut unique_rows: Vec<Vec<u8>> = Vec::new();
    for (branch, payload) in payloads.iter().enumerate() {
        for row in payload_rows(payload)? {
            if seen.insert(compare.identity(branch, &row)?) {
                unique_rows.push(row);
            }
        }
    }

    Ok(encode_msgpack_array(&unique_rows))
}

#[cfg(test)]
#[path = "union_tests.rs"]
mod tests;
