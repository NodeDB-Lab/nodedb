// SPDX-License-Identifier: BUSL-1.1

//! Column reads of the key-value engine's operations.

use nodedb_physical::physical_plan::{KvBatchIntent, KvCounterShape, KvOp};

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
        // Both answers tell whether the key exists: the affected count of an
        // update, or insert against update.
        KvOp::InsertOnConflictUpdate { updates, .. } | KvOp::FieldSet { updates, .. } => {
            out.kv_key_op = true;
            out.key_lookup = true;
            out.updates(updates);
        }
        KvOp::BatchPut { intent, .. } => match intent {
            KvBatchIntent::Insert
            | KvBatchIntent::InsertIfAbsent
            | KvBatchIntent::UpdateIfPresent => {
                out.kv_key_op = true;
                out.key_lookup = true;
            }
            KvBatchIntent::Merge { updates, .. } => {
                out.kv_key_op = true;
                out.key_lookup = true;
                out.updates(updates);
            }
            // The batch overwrites every key.
            KvBatchIntent::Put
            | KvBatchIntent::Upsert
            | KvBatchIntent::UpsertPreserve { .. }
            | KvBatchIntent::CarryAbsoluteExpiry => {}
        },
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
        // A read, delete, or conditional insert by key reports whether the key exists.
        KvOp::Get { .. }
        | KvOp::Delete { .. }
        | KvOp::GetTtl { .. }
        | KvOp::BatchGet { .. }
        | KvOp::FieldGet { .. }
        | KvOp::GetSet { .. }
        | KvOp::Insert { .. }
        | KvOp::InsertIfAbsent { .. } => {
            out.kv_key_op = true;
            out.key_lookup = true;
        }
        // A transfer also tests the balance it reads from `field`.
        KvOp::Transfer { field, .. } => {
            out.kv_key_op = true;
            out.key_lookup = true;
            out.field(field, Clause::Filter);
        }
        // A counter answers the value it moved, so a delta of 0 reads it.
        KvOp::Incr { shape, .. } | KvOp::IncrFloat { shape, .. } => {
            out.kv_key_op = true;
            out.key_lookup = true;
            match shape {
                // The engine picks the first numeric column of a stored map.
                KvCounterShape::Raw => out.every_column = Some(Clause::Filter),
                KvCounterShape::Typed { column, .. } => {
                    if let Some(column) = column {
                        out.field(column, Clause::Filter);
                    }
                }
            }
        }
        // A move fails on an absent key, and a TTL change reports whether the
        // key exists.
        KvOp::TransferItem { .. } | KvOp::Expire { .. } | KvOp::Persist { .. } => {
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
        // Writes of a caller-supplied entry, sorted-index reads, DDL, and
        // maintenance read no value column in a predicate or an expression.
        KvOp::Put { .. }
        | KvOp::RegisterIndex { .. }
        | KvOp::DropIndex { .. }
        | KvOp::Truncate { .. }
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
