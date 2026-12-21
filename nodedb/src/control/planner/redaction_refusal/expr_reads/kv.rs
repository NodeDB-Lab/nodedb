// SPDX-License-Identifier: BUSL-1.1

//! Column reads of the key-value engine's operations.

use nodedb_physical::physical_plan::KvOp;

use super::reads::{Clause, NodeReads};

pub(super) fn reads(op: &KvOp, out: &mut NodeReads) -> crate::Result<()> {
    match op {
        KvOp::Scan {
            cursor,
            filters,
            computed_columns,
            match_pattern,
            sort_keys,
            ..
        } => {
            out.kv_key_op = true;
            if !cursor.is_empty() {
                out.kv_key_reads.push(Clause::KeyCursor);
            }
            if match_pattern.as_deref().is_some_and(|p| p != "*") {
                out.kv_key_reads.push(Clause::KeyPattern);
            }
            out.filter_bytes(filters)?;
            out.computed_bytes(computed_columns)?;
            out.sort_keys(sort_keys);
        }
        KvOp::InsertOnConflictUpdate { updates, .. } | KvOp::FieldSet { updates, .. } => {
            out.kv_key_op = true;
            out.updates(updates);
        }
        KvOp::PredicateUpdate {
            filters, updates, ..
        } => {
            out.kv_key_op = true;
            out.filter_bytes(filters)?;
            out.updates(updates);
        }
        KvOp::PredicateDelete { filters, .. } => {
            out.kv_key_op = true;
            out.filter_bytes(filters)?;
        }
        KvOp::ResolveWrite(inner) => reads(inner, out)?,
        // A read or delete by key reports whether the key exists.
        KvOp::Get { .. }
        | KvOp::Delete { .. }
        | KvOp::GetTtl { .. }
        | KvOp::BatchGet { .. }
        | KvOp::FieldGet { .. }
        | KvOp::GetSet { .. } => {
            out.kv_key_op = true;
            out.key_lookup = true;
        }
        // `KV_CAS` looks up by key, compares `expected` against the stored
        // bytes/column, and returns `current_value`, so any redacted key or
        // stored column must refuse rather than acting as an oracle.
        KvOp::Cas { .. } => {
            out.kv_key_op = true;
            out.key_lookup = true;
            out.every_column = Some(super::reads::Clause::Filter);
        }
        // Writes of a caller-supplied entry, counters, sorted-index reads,
        // DDL, and maintenance read no value column in a predicate or an
        // expression.
        KvOp::Put { .. }
        | KvOp::Insert { .. }
        | KvOp::InsertIfAbsent { .. }
        | KvOp::Expire { .. }
        | KvOp::Persist { .. }
        | KvOp::BatchPut { .. }
        | KvOp::RegisterIndex { .. }
        | KvOp::DropIndex { .. }
        | KvOp::Truncate { .. }
        | KvOp::Incr { .. }
        | KvOp::IncrFloat { .. }
        | KvOp::Transfer { .. }
        | KvOp::TransferItem { .. }
        | KvOp::RegisterSortedIndex { .. }
        | KvOp::DropSortedIndex { .. }
        | KvOp::SortedIndexRank { .. }
        | KvOp::SortedIndexTopK { .. }
        | KvOp::SortedIndexRange { .. }
        | KvOp::SortedIndexCount { .. }
        | KvOp::SortedIndexScore { .. }
        | KvOp::SortedIndexTxnRead { .. }
        | KvOp::MaterializeScan { .. }
        | KvOp::ResolvedWrite { .. } => {}
    }
    Ok(())
}

#[cfg(test)]
#[path = "kv_tests.rs"]
mod tests;
