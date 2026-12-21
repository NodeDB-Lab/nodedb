// SPDX-License-Identifier: BUSL-1.1

//! Commit-time validation of a transaction's read set against its snapshot.
//!
//! A transaction read every entry at one snapshot ordinal `S`. An entry is
//! unchanged while no committed version of what it observed carries an
//! ordinal above `S`:
//! - a point read: the row's newest stored version, live or tombstone;
//! - a predicate read: the newest version of the collection's slice on the
//!   validating vShard;
//! - a document index read: the newest index entry of the value or range,
//!   which every insert, update, and delete that moved a row into or out of
//!   it wrote. Any other engine's index read takes the collection's newest
//!   version;
//! - a homed read with no collection: the vShard's newest version.
//!
//! Every value reads stored versions only, so every replica that applied
//! the same entries reaches one verdict.

use nodedb_types::calvin::{EngineTag, ReadKeyIdent, VersionedReadEntry};

use crate::data::executor::task::ExecutionTask;
use crate::engine::sparse::btree_versioned::IndexNewestRange;
use crate::types::{DatabaseId, TenantId, VShardId};

use super::super::CoreLoop;

/// Whether a newest ordinal sits at or below `snapshot`.
pub(in crate::data::executor) fn at_or_below(newest: Option<i64>, snapshot: i64) -> bool {
    newest.is_none_or(|newest| newest <= snapshot)
}

impl CoreLoop {
    /// Whether this vShard's slice of a transaction's read set is unchanged
    /// since `snapshot`.
    ///
    /// Validates the entries homed on this request's vShard. An entry homed
    /// elsewhere passes: its home validates it. An entry's home is its
    /// `home_vshard` when set, else its collection's vShard. An entry whose
    /// home names no vShard, or whose collection name does not de-qualify,
    /// fails: every replica refuses it alike. `Err` when a store does not
    /// read.
    pub(in crate::data::executor) fn txn_reads_unchanged(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        reads: &[VersionedReadEntry],
        snapshot: i64,
    ) -> crate::Result<bool> {
        let db = task.request.database_id;
        let tenant = TenantId::new(tid);
        let local = task.request.vshard_id;
        for entry in reads {
            let home = match entry.home_vshard {
                Some(home) if home < VShardId::COUNT => VShardId::new(home),
                Some(_) => return Ok(false),
                None => {
                    match nodedb_types::CollectionKey::from_qualified_str(db, &entry.collection) {
                        Ok(key) => key.vshard(),
                        Err(_) => return Ok(false),
                    }
                }
            };
            if home != local {
                continue;
            }
            if !self.read_unchanged(home, db, tenant, entry, snapshot)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Whether one entry homed on `home` is unchanged since `snapshot`.
    fn read_unchanged(
        &mut self,
        home: VShardId,
        db: DatabaseId,
        tenant: TenantId,
        entry: &VersionedReadEntry,
        snapshot: i64,
    ) -> crate::Result<bool> {
        let collection = entry.collection.as_str();
        if collection.is_empty() {
            return Ok(at_or_below(self.vshard_newest(home)?, snapshot));
        }
        let exact = match &entry.key {
            ReadKeyIdent::Point(key) => self.row_newest(db, tenant, collection, key)?,
            ReadKeyIdent::Predicate => None,
            ReadKeyIdent::IndexEq { field, value } => self.index_newest(
                entry.engine,
                db,
                tenant,
                collection,
                field,
                (Some(value.as_str()), Some(value.as_str())),
            )?,
            ReadKeyIdent::IndexRange { field, lo, hi } => self.index_newest(
                entry.engine,
                db,
                tenant,
                collection,
                field,
                (lo.as_deref(), hi.as_deref()),
            )?,
        };
        let newest = match exact {
            Some(newest) => newest,
            None => self.slice_newest(home, db, tenant, collection)?,
        };
        Ok(at_or_below(newest, snapshot))
    }

    /// The newest versioned index entry of `field` within `bounds`
    /// (inclusive), for a document collection. `None` for any other engine,
    /// whose index reads validate against the collection.
    fn index_newest(
        &self,
        engine: EngineTag,
        db: DatabaseId,
        tenant: TenantId,
        collection: &str,
        field: &str,
        bounds: (Option<&str>, Option<&str>),
    ) -> crate::Result<Option<Option<i64>>> {
        if engine != EngineTag::Document || !self.rows_keyed_as_documents(db, tenant, collection) {
            return Ok(None);
        }
        let (lower, upper) = bounds;
        self.sparse
            .versioned_index_newest_in(IndexNewestRange {
                database_id: db.as_u64(),
                tenant: tenant.as_u64(),
                coll: collection,
                field,
                lower,
                upper,
            })
            .map(Some)
    }
}

#[cfg(test)]
#[path = "reads_tests.rs"]
mod tests;
