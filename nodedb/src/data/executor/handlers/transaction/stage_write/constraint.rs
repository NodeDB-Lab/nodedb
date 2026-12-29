// SPDX-License-Identifier: BUSL-1.1

//! BASE ∪ OVERLAY constraint checks for staged point writes.
//!
//! Primary-key existence and UNIQUE-index conflicts are evaluated against both
//! the durable engine state (BASE) and the not-yet-committed staged writes of
//! the current transaction (OVERLAY). A prior in-transaction tombstone on a
//! primary key makes it "absent" (so a re-insert after an in-transaction
//! delete succeeds). A unique value is judged on the transaction's post-state
//! so far: a staged put under another surrogate that holds it is a conflict,
//! and a base row the transaction rewrote or deleted no longer owns its
//! values. A staged TRUNCATE hides every base row, so only the overlay is
//! consulted afterwards.

use std::collections::{HashMap, HashSet};

use super::context::{CollKey, StageCtx};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::enforcement::unique::{
    PostImage, UniqueScope, check_unique_post_state, claimed_values, violation,
};
use crate::data::executor::enforcement::unique_paths::{UniqueTarget, judged_unique_paths};
use crate::data::executor::handlers::transaction::overlay::{Staged, StagedUniqueCache};
use crate::engine::document::store::{CollectionConfig, DocumentEngine, IndexPath, StorageKey};
use crate::types::{DatabaseId, TenantId, TxnId};

/// The transaction and collection one staged statement writes.
pub(in crate::data::executor) struct StagedStatement<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub txn_id: TxnId,
    pub coll_key: &'a (DatabaseId, TenantId, String),
}

/// The overlay's verdict on a primary key within the current transaction.
pub(super) enum OverlayPk {
    /// A put is staged for this key: present regardless of base.
    Present,
    /// A tombstone is staged for this key, or the collection is truncated in
    /// this transaction: absent regardless of base.
    Absent,
    /// Nothing staged for this key: fall back to base.
    Unstaged,
}

impl CoreLoop {
    /// Whether the base rows of `coll_key` are visible inside `txn_id`.
    /// `false` after a staged TRUNCATE of the collection.
    pub(super) fn stage_base_visible(&self, txn_id: TxnId, coll_key: &CollKey) -> bool {
        self.txn_overlays
            .get(&txn_id)
            .is_none_or(|overlay| overlay.base_visible(coll_key))
    }

    /// True when the primary key is present under BASE ∪ OVERLAY semantics.
    pub(super) fn stage_pk_present(
        &self,
        ctx: &StageCtx<'_>,
        storage_key: &StorageKey,
        overlay: OverlayPk,
    ) -> crate::Result<bool> {
        match overlay {
            OverlayPk::Present => Ok(true),
            OverlayPk::Absent => Ok(false),
            OverlayPk::Unstaged => {
                // Read-only base existence probe: open a scratch write txn (so
                // the probe is linearizable with the durable apply that COMMIT
                // will perform) and DROP it without committing — no durable
                // write happens here.
                let txn = self.sparse.begin_write()?;
                let exists = self.sparse.exists_in_txn(
                    &txn,
                    ctx.database_id,
                    ctx.tid,
                    ctx.collection,
                    storage_key,
                )?;
                drop(txn);
                Ok(exists)
            }
        }
    }

    /// Reject the incoming document if it violates a UNIQUE index under
    /// BASE ∪ OVERLAY.
    pub(super) fn stage_unique_check(
        &self,
        ctx: &StageCtx<'_>,
        config: &CollectionConfig,
        incoming_doc: &nodedb_types::Value,
    ) -> crate::Result<()> {
        self.stage_statement_unique_check(
            &StagedStatement {
                database_id: ctx.database_id,
                tid: ctx.tid,
                txn_id: ctx.txn_id,
                coll_key: &ctx.coll_key,
            },
            config,
            &[(ctx.surrogate.0, incoming_doc)],
        )
    }

    /// Judge the stored post-images one staged UPDATE statement writes, all
    /// together, under BASE ∪ OVERLAY. A value one row of the statement
    /// releases is free for another. A collection with no UNIQUE index
    /// decodes nothing.
    pub(in crate::data::executor) fn stage_stored_unique_check(
        &self,
        statement: &StagedStatement<'_>,
        rows: &[(u32, &[u8])],
    ) -> crate::Result<()> {
        let collection = statement.coll_key.2.as_str();
        let Some(config) = self.unique_config(statement.database_id, statement.tid, collection)
        else {
            return Ok(());
        };
        let docs = rows
            .iter()
            .map(|(_, body)| self.decode_stored_value(config, body))
            .collect::<crate::Result<Vec<_>>>()?;
        let incoming: Vec<(u32, &nodedb_types::Value)> = rows
            .iter()
            .zip(&docs)
            .map(|((surrogate, _), doc)| (*surrogate, doc))
            .collect();
        self.stage_statement_unique_check(statement, config, &incoming)
    }

    /// Judge all entries currently in `txn_overlays[txn_id]` for `coll_key`
    /// against UNIQUE constraints after staging a statement directly into the
    /// overlay, treating `written` surrogates as judged claims and prior
    /// overlay entries as unjudged blockers.
    pub(in crate::data::executor) fn stage_overlay_unique_post_state(
        &self,
        statement: &StagedStatement<'_>,
        written: &HashSet<u32>,
    ) -> crate::Result<()> {
        if written.is_empty() {
            return Ok(());
        }
        let collection = statement.coll_key.2.as_str();
        let Some(config) = self.unique_config(statement.database_id, statement.tid, collection)
        else {
            return Ok(());
        };
        let Some(overlay) = self.txn_overlays.get(&statement.txn_id) else {
            return Ok(());
        };
        let mut staged: Vec<(u32, Option<nodedb_types::Value>, bool)> = Vec::new();
        for item in overlay.iter_for_collection(statement.coll_key) {
            let (surrogate, value) = item?;
            let is_judged = written.contains(&surrogate);
            match &*value {
                Staged::Put(body) => staged.push((
                    surrogate,
                    Some(self.decode_stored_value(config, body)?),
                    is_judged,
                )),
                Staged::Tombstone => staged.push((surrogate, None, is_judged)),
            }
        }
        let rows: Vec<PostImage<'_>> = staged
            .iter()
            .map(|(surrogate, doc, judged)| PostImage {
                surrogate: *surrogate,
                doc: doc.as_ref(),
                judged: *judged,
            })
            .collect();
        check_unique_post_state(
            &UniqueScope {
                sparse: &self.sparse,
                maintained: &self.maintained_indexes,
                database_id: statement.database_id,
                tid: statement.tid,
                collection,
                paths: &config.index_paths,
                base_visible: overlay.base_visible(statement.coll_key),
                crs: &self.crs_context(),
            },
            &rows,
        )
    }

    /// Judge `incoming` against the transaction's post-state so far using the
    /// collection's incremental [`StagedUniqueCache`]: only surrogates touched
    /// since the previous statement are decoded, so N sequential inserts take
    /// O(N) total time instead of O(N^2) (#775). COMMIT judges the whole record
    /// again, since a concurrent transaction can claim the value in between.
    fn stage_statement_unique_check(
        &self,
        statement: &StagedStatement<'_>,
        config: &CollectionConfig,
        incoming: &[(u32, &nodedb_types::Value)],
    ) -> crate::Result<()> {
        let paths = judged_unique_paths(
            &self.maintained_indexes,
            UniqueTarget {
                database_id: statement.database_id,
                tid: statement.tid,
                collection: statement.coll_key.2.as_str(),
            },
            &config.index_paths,
        )?;
        if paths.is_empty() {
            return Ok(());
        }
        let crs = self.crs_context();
        let written: HashSet<u32> = incoming.iter().map(|(surrogate, _)| *surrogate).collect();
        let overlay = self.txn_overlays.get(&statement.txn_id);
        let base_visible = overlay.is_none_or(|ov| ov.base_visible(statement.coll_key));
        let paths_key = unique_paths_signature(&paths);

        let Some(ov) = overlay else {
            let rows: Vec<PostImage<'_>> = incoming
                .iter()
                .map(|(surrogate, doc)| PostImage {
                    surrogate: *surrogate,
                    doc: Some(*doc),
                    judged: true,
                })
                .collect();
            return check_unique_post_state(
                &UniqueScope {
                    sparse: &self.sparse,
                    maintained: &self.maintained_indexes,
                    database_id: statement.database_id,
                    tid: statement.tid,
                    collection: statement.coll_key.2.as_str(),
                    paths: &config.index_paths,
                    base_visible: true,
                    crs: &crs,
                },
                &rows,
            );
        };

        let Some(cache_cell) = ov.staged_unique_cache(statement.coll_key) else {
            let rows: Vec<PostImage<'_>> = incoming
                .iter()
                .map(|(surrogate, doc)| PostImage {
                    surrogate: *surrogate,
                    doc: Some(*doc),
                    judged: true,
                })
                .collect();
            return check_unique_post_state(
                &UniqueScope {
                    sparse: &self.sparse,
                    maintained: &self.maintained_indexes,
                    database_id: statement.database_id,
                    tid: statement.tid,
                    collection: statement.coll_key.2.as_str(),
                    paths: &config.index_paths,
                    base_visible,
                    crs: &crs,
                },
                &rows,
            );
        };

        let mut cache_guard = cache_cell.borrow_mut();
        let needs_rebuild = cache_guard
            .as_ref()
            .is_none_or(|c| c.paths_key != paths_key);
        if needs_rebuild {
            let mut cache = StagedUniqueCache::new(paths_key);
            for item in ov.iter_for_collection(statement.coll_key) {
                let (surrogate, value) = item?;
                match &*value {
                    Staged::Put(body) => {
                        let doc = self.decode_stored_document(config, body)?;
                        let entries = doc_unique_entries(&doc, &paths, &crs);
                        cache.insert(surrogate, entries);
                    }
                    Staged::Tombstone => {
                        cache.staged_surrogates.insert(surrogate);
                    }
                }
            }
            *cache_guard = Some(cache);
        } else if let Some(cache) = cache_guard.as_mut() {
            let dirty: Vec<u32> = cache.dirty.drain().collect();
            let refresh_result: crate::Result<()> = (|| {
                for surrogate in dirty {
                    cache.evict(surrogate);
                    match ov.get(statement.coll_key, surrogate)?.as_deref() {
                        Some(Staged::Put(body)) => {
                            let doc = self.decode_stored_document(config, body)?;
                            let entries = doc_unique_entries(&doc, &paths, &crs);
                            cache.insert(surrogate, entries);
                        }
                        Some(Staged::Tombstone) => {
                            cache.staged_surrogates.insert(surrogate);
                        }
                        None => {
                            cache.staged_surrogates.remove(&surrogate);
                        }
                    }
                }
                Ok(())
            })();
            if let Err(err) = refresh_result {
                *cache_guard = None;
                return Err(err);
            }
        }

        let Some(cache) = cache_guard.as_ref() else {
            return Ok(());
        };
        let collection = statement.coll_key.2.as_str();
        let doc_engine = DocumentEngine::new(&self.sparse, statement.database_id, statement.tid);
        let last_write: HashMap<u32, usize> = incoming
            .iter()
            .enumerate()
            .map(|(idx, (surrogate, _))| (*surrogate, idx))
            .collect();

        for path in &paths {
            let mut batch_claims: HashMap<String, u32> = HashMap::new();
            let mut ordered: Vec<(String, u32)> = Vec::new();
            for (idx, (surrogate, doc)) in incoming.iter().enumerate() {
                if last_write.get(surrogate) != Some(&idx) {
                    continue;
                }
                for needle in claimed_values(doc, path, &crs) {
                    if batch_claims.contains_key(&needle) {
                        return Err(violation(collection, path, &needle));
                    }
                    batch_claims.insert(needle.clone(), *surrogate);
                    ordered.push((needle, *surrogate));
                }
            }
            for (needle, owner) in ordered {
                if cache.has_foreign_holder(&path.name, &needle, &written) {
                    return Err(violation(collection, path, &needle));
                }
                if base_visible {
                    let stored = doc_engine.index_lookup(collection, &path.path, &needle, None)?;
                    let foreign_owner = stored.iter().any(|key| {
                        let holder = key.surrogate().as_u32();
                        holder != owner
                            && !written.contains(&holder)
                            && !cache.staged_surrogates.contains(&holder)
                    });
                    if foreign_owner {
                        return Err(violation(collection, path, &needle));
                    }
                }
            }
        }
        Ok(())
    }

    /// Evaluate table-level `CHECK` constraints against one staged document
    /// post-image (`Binary Tuple` when strict, MessagePack otherwise).
    pub(in crate::data::executor) fn stage_check_doc_constraints(
        &self,
        body: &[u8],
        identity: &nodedb_types::RowIdentity,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> crate::Result<()> {
        let config_key = (
            DatabaseId::new(database_id),
            TenantId::new(tid),
            collection.to_string(),
        );
        if self
            .judged_doc_config(&config_key)
            .is_none_or(|config| config.check_constraints.is_empty())
        {
            return Ok(());
        }
        let schema = self.resolve_strict_schema(database_id, tid, collection);
        let identity_column = self.identity_column(database_id, tid, collection);
        self.check_stored_document_constraints(
            &config_key,
            body,
            schema.as_ref(),
            Some(identity),
            &identity_column,
        )
        .map_err(crate::Error::DataPlane)
    }
}

fn unique_paths_signature(paths: &[&IndexPath]) -> Vec<String> {
    paths
        .iter()
        .map(|p| {
            format!(
                "{}|{}|{}|{}|{:?}",
                p.name, p.path, p.is_array, p.case_insensitive, p.predicate
            )
        })
        .collect()
}

fn doc_unique_entries(
    doc: &serde_json::Value,
    paths: &[&IndexPath],
    crs: &nodedb_crs::CrsContext<'_>,
) -> Vec<(String, String)> {
    let mut entries = Vec::new();
    for path in paths {
        for needle in claimed_values(doc, path, crs) {
            entries.push((path.name.clone(), needle));
        }
    }
    entries
}

#[cfg(test)]
#[path = "constraint_tests.rs"]
mod tests;
