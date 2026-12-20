// SPDX-License-Identifier: BUSL-1.1

//! Bring one maintained path's entries to its owners' spec, inside the
//! transaction that changes the collection's maintained set.
//!
//! A build adds an owner to a path and a retire removes one. The entries
//! follow the path's effective owner. When that owner's entry shape
//! changes, the entries are purged and written again from every stored
//! version under the new shape. A path with no owner left keeps no entry.
//! A change that keeps the shape writes nothing.
//!
//! Every step is fenced first. A stale step changes nothing, and a step of
//! a newer incarnation discards the set and every entry of the collection.

use redb::WriteTransaction;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::maintained_indexes::PreparedSet;
use crate::data::executor::sparse_body_format::SparseBodyFormatRef;
use crate::engine::document::predicate::IndexPredicate;
use crate::engine::sparse::btree::{EntryShape, FenceVerdict, MaintainedIndexSet, MaintainedOwner};
use nodedb_physical::physical_plan::{
    DocIndexFence, DocIndexOwner, RegisteredIndex, RegisteredIndexState,
};

/// The path a set change touches, and the collection it lives in.
pub(super) struct PathChange<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
    pub path: &'a str,
    /// The path's entry shape before the change. `None` when no owner kept
    /// it.
    pub before: Option<EntryShape>,
    /// How the collection's stored bodies are encoded.
    pub body_format: SparseBodyFormatRef<'a>,
}

impl CoreLoop {
    /// Make the entries of `change.path` match `set`, the collection's set
    /// after the change, within `txn`. Does NOT commit. Returns how many
    /// entries the purge removed.
    pub(super) fn settle_maintained_path_in_txn(
        &self,
        txn: &WriteTransaction,
        set: &MaintainedIndexSet,
        change: PathChange<'_>,
    ) -> crate::Result<usize> {
        let PathChange {
            database_id,
            tid,
            collection,
            path,
            before,
            body_format,
        } = change;
        let after = set.effective(path);
        if before == after.map(|spec| spec.shape()) {
            return Ok(0);
        }
        let removed = self.sparse.versioned_index_drop_field_in_txn(
            txn,
            database_id,
            tid,
            collection,
            path,
        )?;
        let Some(spec) = after else {
            return Ok(removed);
        };
        let predicate = parse_predicate(spec.predicate.as_deref())?;
        self.backfill_versioned_index(
            txn,
            &super::index_backfill_versions::VersionedBackfill {
                database_id,
                tid,
                collection,
                path,
                is_array: spec.is_array,
                case_insensitive: spec.case_insensitive,
                predicate: predicate.as_ref(),
                body_format,
            },
        )?;
        Ok(removed)
    }
}

/// The path and owner a fenced step names, and its fence.
pub(super) struct FencedStep<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
    pub path: &'a str,
    pub owner: &'a DocIndexOwner,
    pub fence: DocIndexFence,
}

impl CoreLoop {
    /// Judge `step` against `set`, read inside `txn`. A step of a newer
    /// incarnation removes every index entry of the collection within `txn`
    /// and resets `set` to that incarnation, then applies. Does NOT commit.
    /// The caller raises the step's fence once it applied.
    pub(super) fn fence_step_in_txn(
        &self,
        txn: &WriteTransaction,
        set: &mut MaintainedIndexSet,
        step: &FencedStep<'_>,
    ) -> crate::Result<FenceVerdict> {
        let verdict = set.judge(step.path, step.owner, step.fence);
        match verdict {
            FenceVerdict::Stale | FenceVerdict::Apply => {}
            FenceVerdict::NewIncarnation => {
                for field in self.sparse.versioned_index_fields_in_txn(
                    txn,
                    step.database_id,
                    step.tid,
                    step.collection,
                    "",
                )? {
                    self.sparse.versioned_index_drop_field_in_txn(
                        txn,
                        step.database_id,
                        step.tid,
                        step.collection,
                        &field,
                    )?;
                }
                set.reset(step.fence.incarnation);
            }
        }
        Ok(verdict)
    }

    /// Record a step that changes no path: raise its fence in the committed
    /// set, in a transaction of its own. The mirror holds no fence, so it
    /// stays as it is. A step whose fence `committed` already holds writes
    /// nothing, so a re-delivered step costs no storage write.
    pub(super) fn raise_fence_only(
        &self,
        committed: &MaintainedIndexSet,
        step: &FencedStep<'_>,
    ) -> crate::Result<()> {
        if committed
            .fence_of(step.path, step.owner)
            .is_some_and(|held| held >= step.fence)
        {
            return Ok(());
        }
        let txn = self.sparse.begin_write()?;
        let mut set = self.sparse.maintained_indexes_in_txn(
            &txn,
            step.database_id,
            step.tid,
            step.collection,
        )?;
        set.raise_fence(step.path, step.owner, step.fence);
        self.sparse.put_maintained_indexes_in_txn(&txn, &set)?;
        txn.commit().map_err(|e| crate::Error::Storage {
            engine: "sparse".into(),
            detail: format!("index fence commit: {e}"),
        })
    }

    /// Adopt `Ready` secondary indexes that are not yet in `maintained_indexes`
    /// when this core holds zero rows for the collection.
    ///
    /// A secondary index created inside `BEGIN ... COMMIT` on a brand-new empty
    /// collection is stamped `Ready` without dispatching a `SecondaryIndexBuild`.
    /// Marking it maintained here keeps `judged_unique_paths` from rejecting the
    /// transaction's subsequent `INSERT` with `StalePinnedSchema`. A non-empty
    /// collection is left untouched so it can never be marked maintained without
    /// a real backfill.
    pub(in crate::data::executor) fn adopt_empty_ready_indexes(
        &mut self,
        database_id: crate::types::DatabaseId,
        tid: u64,
        collection: &str,
        incarnation: nodedb_types::Hlc,
        indexes: &[RegisteredIndex],
    ) -> crate::Result<()> {
        let db = database_id.as_u64();
        let mut missing: Vec<(&str, MaintainedOwner)> = Vec::new();
        for idx in indexes {
            if !matches!(idx.state, RegisteredIndexState::Ready) {
                continue;
            }
            // Auto-derived declared-field indexes (`derive_auto_indexes`) go
            // through their own fenced build/reconcile lane; never bypass it.
            if !idx.unique
                && !idx.case_insensitive
                && idx.predicate.is_none()
                && idx.path.strip_prefix("$.") == Some(idx.name.as_str())
            {
                continue;
            }
            let is_array = idx.path.ends_with("[]");
            let path = idx.path.strip_suffix("[]").unwrap_or(&idx.path);
            let parsed_predicate = parse_predicate(idx.predicate.as_deref())?;
            let already_maintained = self
                .maintained_indexes
                .path(db, tid, collection, path)
                .is_some_and(|kept| {
                    kept.unique == idx.unique
                        && kept.is_array == is_array
                        && kept.case_insensitive == idx.case_insensitive
                        && kept.predicate == parsed_predicate
                });
            if !already_maintained {
                missing.push((
                    path,
                    MaintainedOwner {
                        owner: DocIndexOwner::Named(idx.name.clone()),
                        is_array,
                        unique: idx.unique,
                        case_insensitive: idx.case_insensitive,
                        predicate: idx.predicate.clone(),
                    },
                ));
            }
        }
        if missing.is_empty() {
            return Ok(());
        }

        let mut has_rows = false;
        self.for_each_current_row(db, tid, collection, |_, _| {
            has_rows = true;
            Ok(std::ops::ControlFlow::Break(()))
        })?;
        if has_rows {
            return Ok(());
        }

        let txn = self.sparse.begin_write()?;
        let mut set = self
            .sparse
            .maintained_indexes_in_txn(&txn, db, tid, collection)?;
        if incarnation > set.incarnation {
            set.reset(incarnation);
        }
        for (path, spec) in missing {
            set.add_owner(path, spec);
        }
        self.sparse.put_maintained_indexes_in_txn(&txn, &set)?;
        let prepared = PreparedSet::of(&set)?;
        txn.commit().map_err(|e| crate::Error::Storage {
            engine: "sparse".into(),
            detail: format!("adopt empty ready indexes commit: {e}"),
        })?;
        self.maintained_indexes.apply(prepared);
        Ok(())
    }
}

/// Parse a partial-index predicate. The DDL layer checks the text at
/// CREATE INDEX, so a text that does not parse here drifted from the
/// grammar. Writing the index without it over-populates a partial index.
pub(super) fn parse_predicate(text: Option<&str>) -> crate::Result<Option<IndexPredicate>> {
    match text {
        Some(text) => IndexPredicate::parse(text)
            .map(Some)
            .ok_or_else(|| crate::Error::Internal {
                detail: format!("partial-index predicate failed to parse: {text}"),
            }),
        None => Ok(None),
    }
}
