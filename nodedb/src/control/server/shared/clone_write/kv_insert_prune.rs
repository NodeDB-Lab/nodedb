// SPDX-License-Identifier: BUSL-1.1

//! Prunes the entries a clone KV insert skips from a batch write.

use std::collections::HashSet;

use nodedb_physical::physical_plan::{KvOp, PhysicalPlan};
use nodedb_types::RlsWriteCheck;

/// Remove entries skipped due to `InsertIfAbsent` on source-existing keys
/// while preserving `surrogates` alignment, `rls_write_check`, and all other
/// `BatchPut` fields.
pub(super) fn prune_skipped_batch_entries(plan: &mut PhysicalPlan, skip_indices: &HashSet<usize>) {
    if skip_indices.is_empty() {
        return;
    }
    if let PhysicalPlan::Kv(KvOp::BatchPut {
        collection,
        declared_columns,
        entries,
        entry_ttls_ms,
        intent,
        surrogates,
        returning,
        rls_filters,
        rls_write_check,
    }) = plan
    {
        let kept_entries: Vec<(Vec<u8>, Vec<u8>)> = entries
            .iter()
            .enumerate()
            .filter(|(idx, _)| !skip_indices.contains(idx))
            .map(|(_, entry)| entry.clone())
            .collect();
        let kept_entry_ttls_ms: Vec<u64> = if entry_ttls_ms.is_empty() {
            Vec::new()
        } else {
            entry_ttls_ms
                .iter()
                .enumerate()
                .filter(|(idx, _)| !skip_indices.contains(idx))
                .map(|(_, ttl)| *ttl)
                .collect()
        };
        let kept_surrogates: Vec<_> = if surrogates.is_empty() {
            Vec::new()
        } else {
            surrogates
                .iter()
                .enumerate()
                .filter(|(idx, _)| !skip_indices.contains(idx))
                .map(|(_, s)| *s)
                .collect()
        };
        let preserved_write_check: RlsWriteCheck = rls_write_check.clone();
        *plan = PhysicalPlan::Kv(KvOp::BatchPut {
            collection: collection.clone(),
            declared_columns: declared_columns.clone(),
            entries: kept_entries,
            entry_ttls_ms: kept_entry_ttls_ms,
            intent: intent.clone(),
            surrogates: kept_surrogates,
            returning: returning.clone(),
            rls_filters: rls_filters.clone(),
            rls_write_check: preserved_write_check,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_physical::physical_plan::{KvBatchIntent, KvDeclaredColumns};
    use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

    #[test]
    fn prune_skipped_batch_entries_keeps_entry_ttls_ms_in_lockstep() {
        let mut plan = PhysicalPlan::Kv(KvOp::BatchPut {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cache"),
            declared_columns: KvDeclaredColumns::none(),
            entries: vec![
                (b"k1".to_vec(), b"v1".to_vec()),
                (b"k2".to_vec(), b"v2".to_vec()),
                (b"k3".to_vec(), b"v3".to_vec()),
            ],
            entry_ttls_ms: vec![60_000, 0, 120_000],
            intent: KvBatchIntent::InsertIfAbsent,
            surrogates: vec![Surrogate::new(1), Surrogate::new(2), Surrogate::new(3)],
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
        });
        let skip = HashSet::from([0usize]);
        prune_skipped_batch_entries(&mut plan, &skip);
        match plan {
            PhysicalPlan::Kv(KvOp::BatchPut {
                entries,
                entry_ttls_ms,
                surrogates,
                ..
            }) => {
                assert_eq!(
                    entries,
                    vec![
                        (b"k2".to_vec(), b"v2".to_vec()),
                        (b"k3".to_vec(), b"v3".to_vec()),
                    ]
                );
                assert_eq!(entry_ttls_ms, vec![0, 120_000]);
                assert_eq!(surrogates, vec![Surrogate::new(2), Surrogate::new(3)]);
            }
            other => panic!("expected BatchPut, got {other:?}"),
        }
    }
}
