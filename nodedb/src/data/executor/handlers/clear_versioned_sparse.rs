// SPDX-License-Identifier: BUSL-1.1

//! The sparse step of a collection clear: every versioned document and
//! index entry, and when the caller says so its maintained index set.

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::reclaim_retry::retry_reclaim;

/// What a clear does with the collection's maintained index set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::data::executor) enum MaintainedSetFate {
    /// The set stays. The collection maintains the same paths over no row.
    Keep,
    /// The set goes in the clear's own transaction, and then from the
    /// mirror. A dropped collection takes this, and so does a snapshot
    /// install, whose snapshot carries the set of the entries it installs.
    Forget,
}

/// How a collection clear treats the collection's definition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::data::executor) enum CollectionClear {
    /// The collection leaves the core: its definition and its maintained
    /// set go.
    Drop,
    /// The definition stays. The field names the maintained set's fate.
    KeepDefinition(MaintainedSetFate),
}

impl CollectionClear {
    /// Whether the collection's schema and derived metadata stay.
    pub(in crate::data::executor) fn keeps_definition(self) -> bool {
        match self {
            Self::Drop => false,
            Self::KeepDefinition(_) => true,
        }
    }

    /// What the clear does with the maintained set.
    pub(in crate::data::executor) fn maintained_set(self) -> MaintainedSetFate {
        match self {
            Self::Drop => MaintainedSetFate::Forget,
            Self::KeepDefinition(fate) => fate,
        }
    }
}

impl CoreLoop {
    /// Remove every version of every document and index entry of one
    /// collection. Returns `(doc_versions_removed, index_versions_removed)`.
    ///
    /// [`MaintainedSetFate::Forget`] removes the maintained set in the same
    /// transaction as the rows, so no commit keeps a set whose entries
    /// left. The mirror drops it after that commit.
    pub(in crate::data::executor) fn clear_versioned_sparse(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        maintained_set: MaintainedSetFate,
    ) -> crate::Result<(usize, usize)> {
        let removed = retry_reclaim(
            "sparse.delete_all_versioned_for_collection",
            tenant_id,
            collection,
            || match maintained_set {
                MaintainedSetFate::Keep => self.sparse.delete_all_versioned_for_collection(
                    database_id,
                    tenant_id,
                    collection,
                ),
                MaintainedSetFate::Forget => self.sparse.drop_all_versioned_for_collection(
                    database_id,
                    tenant_id,
                    collection,
                ),
            },
        )?;
        match maintained_set {
            MaintainedSetFate::Keep => {}
            MaintainedSetFate::Forget => {
                self.maintained_indexes
                    .remove(database_id, tenant_id, collection);
            }
        }
        Ok(removed)
    }
}

#[cfg(test)]
#[path = "clear_versioned_sparse_tests.rs"]
mod tests;
