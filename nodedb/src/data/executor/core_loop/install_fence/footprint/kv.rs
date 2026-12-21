// SPDX-License-Identifier: BUSL-1.1

//! Footprints of KV ops.
//!
//! A KV write keys the collections it writes. A sync frame, a write with
//! sync provenance, also keys the high-water mark of its stream. A
//! sorted-index op that names only its index keys the collection the core
//! registered the index over, and is a task of its whole database when no
//! such index is registered.

use nodedb_physical::physical_plan::KvOp;

use super::class::{Footprint, Scope};
use super::keys::{KeySet, read_of, write_of};

pub(super) fn kv_footprint(op: &KvOp, scope: &Scope<'_>) -> Footprint {
    match op {
        KvOp::Get { collection, .. }
        | KvOp::Scan { collection, .. }
        | KvOp::GetTtl { collection, .. }
        | KvOp::BatchGet { collection, .. }
        | KvOp::FieldGet { collection, .. }
        | KvOp::SortedIndexTxnRead { collection, .. }
        | KvOp::MaterializeScan { collection, .. } => read_of(collection, scope),
        KvOp::Put {
            collection,
            provenance,
            ..
        }
        | KvOp::Delete {
            collection,
            provenance,
            ..
        } => KeySet::new(scope)
            .collection(collection)
            .sync(provenance.as_ref())
            .write(),
        KvOp::Insert { collection, .. }
        | KvOp::InsertIfAbsent { collection, .. }
        | KvOp::InsertOnConflictUpdate { collection, .. }
        | KvOp::Expire { collection, .. }
        | KvOp::Persist { collection, .. }
        | KvOp::BatchPut { collection, .. }
        | KvOp::RegisterIndex { collection, .. }
        | KvOp::DropIndex { collection, .. }
        | KvOp::FieldSet { collection, .. }
        | KvOp::Truncate { collection, .. }
        | KvOp::Incr { collection, .. }
        | KvOp::IncrFloat { collection, .. }
        | KvOp::Cas { collection, .. }
        | KvOp::GetSet { collection, .. }
        | KvOp::Transfer { collection, .. }
        | KvOp::RegisterSortedIndex { collection, .. }
        | KvOp::PredicateUpdate { collection, .. }
        | KvOp::PredicateDelete { collection, .. } => write_of(collection, scope),
        KvOp::TransferItem {
            source_collection,
            dest_collection,
            ..
        } => KeySet::new(scope)
            .collection(source_collection)
            .collection(dest_collection)
            .write(),
        KvOp::ResolvedWrite { mutations, .. } => mutations
            .iter()
            .fold(KeySet::new(scope), |keys, mutation| {
                keys.collection(mutation.collection())
            })
            .write(),
        // The resolve pass reads what the wrapped write writes.
        KvOp::ResolveWrite(inner) => kv_footprint(inner, scope),
        KvOp::DropSortedIndex { index_name } => match sorted_index_keys(index_name, scope) {
            Some(keys) => keys.write(),
            None => scope.whole_database(),
        },
        KvOp::SortedIndexRank { index_name, .. }
        | KvOp::SortedIndexTopK { index_name, .. }
        | KvOp::SortedIndexRange { index_name, .. }
        | KvOp::SortedIndexCount { index_name, .. }
        | KvOp::SortedIndexScore { index_name, .. } => match sorted_index_keys(index_name, scope) {
            Some(keys) => keys.read(),
            None => scope.whole_database(),
        },
    }
}

/// The key of the collection the sorted index `index_name` covers. `None`
/// when the request's database and tenant register no such index.
fn sorted_index_keys<'s>(index_name: &str, scope: &'s Scope<'s>) -> Option<KeySet<'s>> {
    let collection = scope
        .registry
        .sorted_index_collection(scope.db, scope.tenant, index_name)?;
    Some(KeySet::new(scope).stored(&collection))
}

#[cfg(test)]
#[path = "kv_tests.rs"]
mod tests;
