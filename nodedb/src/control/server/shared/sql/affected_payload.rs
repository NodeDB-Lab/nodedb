// SPDX-License-Identifier: BUSL-1.1

//! The sum of two write answers.
//!
//! A Calvin slice answers one reply for all its plans, and a transaction folds
//! one answer from its slices. Each adds the affected counts of what it holds.

use nodedb_query::msgpack_scan::{extract_field, read_integer, read_str};

use super::staging_predicates::{
    extract_affected_count, extract_kv_conflict_op, extract_rejected_count,
};

/// The fields of a staged write's MessagePack answer that add up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AffectedFields<'a> {
    pub affected: u64,
    pub rejected: u64,
    pub collection: Option<&'a str>,
    pub op: Option<&'a str>,
}

/// Read `payload`'s count fields in place, with no decoded tree. `None` when it
/// carries no count. The key order matches `extract_affected_count`.
pub fn read_affected_fields(payload: &[u8]) -> Option<AffectedFields<'_>> {
    let integer = |key: &str| {
        extract_field(payload, 0, key)
            .and_then(|(start, _)| read_integer(payload, start))
            .and_then(|value| u64::try_from(value).ok())
    };
    let text =
        |key: &str| extract_field(payload, 0, key).and_then(|(start, _)| read_str(payload, start));
    let affected = ["affected", "truncated", "inserted", "accepted", "deleted"]
        .into_iter()
        .find_map(integer)?;
    Some(AffectedFields {
        affected,
        rejected: integer("rejected").unwrap_or(0),
        collection: text("collection"),
        op: text("op"),
    })
}

/// `first` with its affected and rejected counts raised by `second`'s, `None`
/// when either carries no affected count. Fields only `second` carries join it.
/// A `collection` beside two `rejected` counts stays `first`'s: only a staged
/// ingest's answer carries `rejected`, and it names no collection. An `op` of `insert`
/// on either side answers `insert`, as an `ON CONFLICT DO UPDATE` of mixed rows
/// tags `INSERT`. The encoding has a fixed key order, so one input pair encodes
/// to one output on every node.
pub fn merge_affected_payloads(first: &[u8], second: &[u8]) -> Option<Vec<u8>> {
    let affected = extract_affected_count(first)?.saturating_add(extract_affected_count(second)?);
    let rejected = extract_rejected_count(first).saturating_add(extract_rejected_count(second));
    let op = merged_op(
        extract_kv_conflict_op(first),
        extract_kv_conflict_op(second),
    );
    let serde_json::Value::Object(mut merged) = nodedb_types::json_from_msgpack(first).ok()? else {
        return None;
    };
    if let Ok(serde_json::Value::Object(incoming)) = nodedb_types::json_from_msgpack(second) {
        for (key, value) in incoming {
            merged.entry(key).or_insert(value);
        }
    }
    merged.insert("affected".to_owned(), serde_json::Value::from(affected));
    if rejected > 0 {
        merged.insert("rejected".to_owned(), serde_json::Value::from(rejected));
    }
    if let Some(op) = op {
        merged.insert("op".to_owned(), serde_json::Value::from(op));
    }
    nodedb_types::json_to_msgpack(&serde_json::Value::Object(merged)).ok()
}

fn merged_op(first: Option<String>, second: Option<String>) -> Option<String> {
    match (first, second) {
        (Some(first), Some(second)) if first == "insert" || second == "insert" => {
            Some("insert".to_owned())
        }
        (Some(op), _) | (_, Some(op)) => Some(op),
        (None, None) => None,
    }
}

#[cfg(test)]
#[path = "affected_payload_tests.rs"]
mod tests;
