// SPDX-License-Identifier: BUSL-1.1

//! Full-text postings for restored documents.
//!
//! A snapshot carries document versions but no full-text postings, and the
//! raw version install bypasses the write path that indexes text. After the
//! versions land, every restored document's versions are replayed into the
//! inverted index in system-time order, each at its own ordinal. A live
//! version indexes its body, and a tombstone removes the text. The index
//! then holds the text history the source held: a read at any cut the
//! snapshot's versions cover matches the words the row held there, and a row
//! the restore replaced no longer matches its old words.
//!
//! Each collection replays in one write transaction. Each version goes
//! through the per-version replay a text-index rebuild also uses.
//!
//! The snapshot also carries every stored sync-frame text version. They
//! install as stored rows. Each document the local store holds no version
//! of after the install replays its frames through the rebuild's frame
//! replay.

use std::collections::BTreeMap;

use nodedb_types::{StorageKey, Surrogate};
use roaring::RoaringBitmap;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::text_rebuild::replay::TextVersion;
use crate::engine::sparse::btree_versioned::{decode_value, parse_sys_from};
use crate::engine::sparse::inverted::IndexDocScope;
use crate::types::{DatabaseId, SyncedTextEntry, TenantId};

/// `(database_id, tenant_id, collection)` of a restored document key.
type CollectionOf = (u64, u64, String);

/// One document version to replay: its row, its ordinal, its stored value.
type VersionToReplay<'a> = (Surrogate, i64, &'a [u8]);

/// `(database_id, tenant_id, collection, doc_id)` of a restored document key.
///
/// Keys are `{db}:{tenant}:{collection}:{doc_id}\x00{sys_from}`. A document
/// id never holds `:`, so the collection is everything between the tenant
/// and the last `:`.
fn document_of(key: &str) -> Option<(CollectionOf, &str)> {
    let mut parts = key.splitn(3, ':');
    let db = parts.next()?.parse().ok()?;
    let tid = parts.next()?.parse().ok()?;
    let rest = parts.next()?.split('\x00').next()?;
    let (collection, doc_id) = rest.rsplit_once(':')?;
    Some(((db, tid, collection.to_string()), doc_id))
}

/// The error for a restored document key the replay cannot read.
fn unreadable_key(key: &str, what: &str) -> crate::Error {
    crate::Error::Storage {
        engine: "sparse".into(),
        detail: format!("restore: document key {key:?} names no {what}"),
    }
}

impl CoreLoop {
    /// Replay the text of every document version the snapshot restored,
    /// then install and replay its sync-frame versions. Returns the
    /// versions replayed. The first failure fails the restore, as a failed
    /// row install does.
    pub(super) fn restore_text_index(
        &mut self,
        snap: &crate::types::TenantDataSnapshot,
    ) -> crate::Result<u64> {
        let mut collections: BTreeMap<CollectionOf, Vec<VersionToReplay<'_>>> = BTreeMap::new();
        for (key, value) in &snap.documents_versioned {
            let (collection, doc_id) =
                document_of(key).ok_or_else(|| unreadable_key(key, "collection"))?;
            let surrogate = StorageKey::parse(doc_id)
                .ok_or_else(|| unreadable_key(key, "row"))?
                .surrogate();
            let sys_from = parse_sys_from(key).ok_or_else(|| unreadable_key(key, "system time"))?;
            collections.entry(collection).or_default().push((
                surrogate,
                sys_from,
                value.as_slice(),
            ));
        }
        let mut replayed = 0u64;
        for ((db, tid, collection), mut versions) in collections {
            versions.sort_unstable_by_key(|(surrogate, sys_from, _)| (*surrogate, *sys_from));
            replayed += self.replay_collection_text(db, tid, &collection, &versions)?;
        }
        replayed += self.restore_synced_text(&snap.synced_text)?;
        Ok(replayed)
    }

    /// Install every sync-frame version in `frames`, then replay the frames
    /// of each document the local document store holds no version of, each
    /// at its own ordinal. A document with a stored body takes its text
    /// from the body alone, as on the source. The check reads the store
    /// after the install, as [`Self::install_synced_text`] reads it. So a
    /// body the install kept counts as a body the snapshot carried. Returns
    /// the frame versions replayed.
    fn restore_synced_text(&self, frames: &[SyncedTextEntry]) -> crate::Result<u64> {
        let mut restored: BTreeMap<CollectionOf, RoaringBitmap> = BTreeMap::new();
        let txn = self.sparse.begin_write()?;
        for frame in frames {
            self.inverted.put_synced_text_in_txn(
                &txn,
                IndexDocScope {
                    database_id: frame.database_id,
                    tid: TenantId::new(frame.tenant_id),
                    collection: &frame.collection,
                    surrogate: Surrogate::new(frame.surrogate),
                    ordinal: frame.ordinal,
                },
                &frame.fields,
            )?;
            restored
                .entry((frame.database_id, frame.tenant_id, frame.collection.clone()))
                .or_default()
                .insert(frame.surrogate);
        }
        txn.commit().map_err(|e| crate::Error::Storage {
            engine: "sparse".into(),
            detail: format!("restore synced text install commit: {e}"),
        })?;
        let mut replayed = 0u64;
        for ((db, tid, collection), framed) in &restored {
            let mut bodiless = RoaringBitmap::new();
            for surrogate in framed {
                let key = StorageKey::for_surrogate(Surrogate::new(surrogate));
                if self
                    .sparse
                    .versioned_latest_sys_from(*db, *tid, collection, &key)?
                    .is_none()
                {
                    bodiless.insert(surrogate);
                }
            }
            replayed += self.replay_synced_text(*db, TenantId::new(*tid), collection, &|s| {
                bodiless.contains(s.as_u32())
            })?;
        }
        Ok(replayed)
    }

    /// Replay `versions`, ordered by row then system time, into the text
    /// index of one collection in one transaction.
    fn replay_collection_text(
        &mut self,
        database_id: u64,
        tid: u64,
        collection: &str,
        versions: &[VersionToReplay<'_>],
    ) -> crate::Result<u64> {
        let config_key = (
            DatabaseId::new(database_id),
            TenantId::new(tid),
            collection.to_string(),
        );
        let txn = self.sparse.begin_write()?;
        let config = self.doc_configs.get(&config_key);
        let mut replayed = 0u64;
        for &(surrogate, ordinal, value) in versions {
            let decoded = decode_value(value)?;
            self.replay_version_text(
                &txn,
                config,
                TextVersion {
                    database_id,
                    tid,
                    collection,
                    surrogate,
                    ordinal,
                    body: decoded.is_live().then_some(decoded.body),
                },
            )?;
            replayed += 1;
        }
        txn.commit().map_err(|e| crate::Error::Storage {
            engine: "sparse".into(),
            detail: format!("restore text replay commit ({collection}): {e}"),
        })?;
        Ok(replayed)
    }
}

#[cfg(test)]
#[path = "text_tests.rs"]
mod tests;
