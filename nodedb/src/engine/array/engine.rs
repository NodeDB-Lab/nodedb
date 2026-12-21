// SPDX-License-Identifier: BUSL-1.1

//! `ArrayEngine` — Data-Plane handle that owns every array's LSM store.
//!
//! The engine is `!Send` (`HashMap` of stores with no sync wrappers).
//! Persistence is owned by the Control Plane: SQL DDL/DML allocates the
//! WAL LSN before dispatch, and the engine only stamps the supplied LSN
//! into the memtable / segment manifest. Recovery routes through the
//! same shared `stamp_*` core.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use nodedb_array::schema::ArraySchema;
use nodedb_array::types::ArrayId;

use super::store::ArrayStore;
use super::store_dir::{
    array_dir, bind_array_dir, check_dir_key, drop_tombstone_dir, read_dir_key, write_dir_key,
};

#[derive(Clone)]
pub struct ArrayEngineConfig {
    /// Root directory containing one subdirectory per array.
    pub root: PathBuf,
    /// Auto-flush when a memtable holds at least this many cells.
    pub flush_cell_threshold: usize,
    /// Optional at-rest encryption key for SEGA segment envelopes.
    pub(super) kek: Option<nodedb_wal::crypto::WalEncryptionKey>,
}

impl std::fmt::Debug for ArrayEngineConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArrayEngineConfig")
            .field("root", &self.root)
            .field("flush_cell_threshold", &self.flush_cell_threshold)
            .field("kek", &self.kek.is_some())
            .finish()
    }
}

impl ArrayEngineConfig {
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            flush_cell_threshold: 4096,
            kek: None,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ArrayEngineError {
    #[error(transparent)]
    Array(#[from] nodedb_array::ArrayError),
    #[error(transparent)]
    Store(#[from] super::store::catalog::ArrayStoreError),
    #[error(transparent)]
    Compaction(#[from] super::compaction::merger::CompactionError),
    #[error("array engine io: {detail}")]
    Io { detail: String },
    #[error("unknown array: {0}")]
    UnknownArray(String),
    #[error("array '{name}' open with different schema")]
    SchemaMismatch { name: String },
}

pub type ArrayEngineResult<T> = Result<T, ArrayEngineError>;

pub struct ArrayEngine {
    pub(super) cfg: ArrayEngineConfig,
    pub(super) arrays: HashMap<ArrayId, ArrayStore>,
}

impl ArrayEngine {
    pub fn new(cfg: ArrayEngineConfig) -> ArrayEngineResult<Self> {
        std::fs::create_dir_all(&cfg.root).map_err(|e| ArrayEngineError::Io {
            detail: format!("mkdir {:?}: {e}", cfg.root),
        })?;
        Ok(Self {
            cfg,
            arrays: HashMap::new(),
        })
    }

    pub fn config(&self) -> &ArrayEngineConfig {
        &self.cfg
    }

    /// Set the memtable cell count at which [`Self::needs_flush`] reports an
    /// array full.
    #[cfg(test)]
    pub(crate) fn set_flush_cell_threshold(&mut self, cells: usize) {
        self.cfg.flush_cell_threshold = cells;
    }

    /// Open or attach to an array.
    ///
    /// Idempotent: if the array is already open with the same
    /// `schema_hash`, this is a no-op so SQL read handlers can call
    /// `open_array` lazily on every request without losing state.
    /// If the array is open with a *different* schema_hash, returns
    /// [`ArrayEngineError::SchemaMismatch`].
    pub fn open_array(
        &mut self,
        id: ArrayId,
        schema: Arc<ArraySchema>,
        schema_hash: u64,
    ) -> ArrayEngineResult<()> {
        if let Some(existing) = self.arrays.get_mut(&id) {
            if existing.schema_hash() == schema_hash {
                // An equal hash means equal content. Only the georef and attr
                // metadata can differ, so the open store adopts the new
                // schema in place.
                existing.adopt_schema(schema);
                return Ok(());
            }
            return Err(ArrayEngineError::SchemaMismatch {
                name: id.name.clone(),
            });
        }
        let dir = array_dir(&self.cfg.root, &id);
        let tombstone = drop_tombstone_dir(&dir);
        if tombstone.exists() {
            return Err(ArrayEngineError::Io {
                detail: format!("array {id:?} has an unpurged drop tombstone at {tombstone:?}"),
            });
        }
        // The key goes in through the constructor: `ArrayStore::open` opens
        // every segment the manifest names, and an encrypted segment opened
        // without it is a typed error.
        bind_array_dir(&dir, &id)?;
        let store = ArrayStore::open(dir, schema, schema_hash, self.cfg.kek.clone())?;
        self.arrays.insert(id, store);
        Ok(())
    }

    pub fn array_ids(&self) -> impl Iterator<Item = &ArrayId> {
        self.arrays.keys()
    }

    /// Each open array with its segments' encoded tile bytes per placement
    /// vShard. Cost is the number of open arrays.
    pub fn placement_bytes_by_array(&self) -> impl Iterator<Item = (&ArrayId, &HashMap<u32, u64>)> {
        self.arrays
            .iter()
            .map(|(id, store)| (id, store.placement_bytes()))
    }

    /// Install the at-rest encryption key for SEGA segment envelopes.
    ///
    /// Propagates the key to every currently-open `ArrayStore` and stores it
    /// so newly-opened arrays also receive it via `open_array`.
    pub fn set_kek(&mut self, kek: nodedb_wal::crypto::WalEncryptionKey) {
        self.cfg.kek = Some(kek.clone());
        for store in self.arrays.values_mut() {
            store.set_kek(kek.clone());
        }
    }

    /// Close an array store and atomically rename its directory to a
    /// deterministic tombstone. A tombstone is intentionally retained until
    /// catalog/surrogate deletion has committed on the Control Plane.
    pub fn stage_drop_array(&mut self, id: &ArrayId) -> ArrayEngineResult<()> {
        let _ = self.arrays.remove(id);
        let dir = array_dir(&self.cfg.root, id);
        let tombstone = drop_tombstone_dir(&dir);
        match (dir.exists(), tombstone.exists()) {
            (true, false) => {
                check_dir_key(&dir, id)?;
                std::fs::rename(&dir, &tombstone).map_err(|e| ArrayEngineError::Io {
                    detail: format!("stage array drop {dir:?} -> {tombstone:?}: {e}"),
                })
            }
            (false, true) | (false, false) => Ok(()),
            (true, true) => Err(ArrayEngineError::Io {
                detail: format!(
                    "array drop has both live and tombstone directories: {dir:?}, {tombstone:?}"
                ),
            }),
        }
    }

    /// Move the store of `from` under `to`: close it and rename its
    /// directory. The caller flushed it first. A finalized-drop tombstone
    /// under `to` is purged before the rename. Idempotent once the directory
    /// sits under `to`, and a no-op on a core that never held the array.
    pub fn rekey_array(&mut self, from: &ArrayId, to: &ArrayId) -> ArrayEngineResult<()> {
        if from == to {
            let dir = array_dir(&self.cfg.root, to);
            if dir.exists() {
                check_dir_key(&dir, to)?;
            }
            return Ok(());
        }
        let _ = self.arrays.remove(from);
        let source = array_dir(&self.cfg.root, from);
        let target = array_dir(&self.cfg.root, to);
        match (source.exists(), target.exists()) {
            (false, false) => Ok(()),
            (false, true) => {
                // Recover from a crash after `rename(&source, &target)` and before
                // `write_dir_key(&target, to)`: finish writing `to`'s key when
                // `target` still holds `from` (or no key).
                match read_dir_key(&target)? {
                    Some(stored) if stored == *to => Ok(()),
                    Some(stored) if stored == *from => write_dir_key(&target, to),
                    Some(stored) => Err(ArrayEngineError::Io {
                        detail: format!(
                            "array directory {target:?} holds array {stored:?}, expected {to:?}"
                        ),
                    }),
                    None => write_dir_key(&target, to),
                }
            }
            (true, true) => Err(ArrayEngineError::Io {
                detail: format!(
                    "array rekey found both source and target directories: {source:?}, {target:?}"
                ),
            }),
            (true, false) => {
                check_dir_key(&source, from)?;
                self.purge_drop_array(to)?;
                if let Some(parent) = target.parent() {
                    std::fs::create_dir_all(parent).map_err(|e| ArrayEngineError::Io {
                        detail: format!("mkdir {parent:?}: {e}"),
                    })?;
                }
                std::fs::rename(&source, &target).map_err(|e| ArrayEngineError::Io {
                    detail: format!("rekey array {source:?} -> {target:?}: {e}"),
                })?;
                // The directory now answers to `to`; its key must say so.
                write_dir_key(&target, to)
            }
        }
    }

    /// Whether this core holds `id` open.
    pub fn is_open(&self, id: &ArrayId) -> bool {
        self.arrays.contains_key(id)
    }

    /// Permanently remove a staged drop tombstone. A live directory is an
    /// invariant violation: purging it could destroy a recreated array.
    pub fn purge_drop_array(&mut self, id: &ArrayId) -> ArrayEngineResult<()> {
        let dir = array_dir(&self.cfg.root, id);
        let tombstone = drop_tombstone_dir(&dir);
        if dir.exists() && tombstone.exists() {
            return Err(ArrayEngineError::Io {
                detail: format!("refusing to purge tombstone while live array exists: {dir:?}"),
            });
        }
        if tombstone.exists() {
            // A tombstone that stores another array's id is not this array's
            // to purge.
            check_dir_key(&tombstone, id)?;
            std::fs::remove_dir_all(&tombstone).map_err(|e| ArrayEngineError::Io {
                detail: format!("purge array tombstone {tombstone:?}: {e}"),
            })?;
        }
        Ok(())
    }

    /// Clear a deterministic tombstone left by a *finalized* prior DROP before
    /// an authorized CREATE opens the replacement store. The caller is
    /// responsible for proving catalog absence before installing the new entry;
    /// this method only enforces the filesystem half of that invariant.
    pub fn purge_finalized_drop_before_open(&mut self, id: &ArrayId) -> ArrayEngineResult<()> {
        self.purge_drop_array(id)
    }

    pub fn store(&self, id: &ArrayId) -> ArrayEngineResult<&ArrayStore> {
        self.arrays
            .get(id)
            .ok_or_else(|| ArrayEngineError::UnknownArray(format!("{:?}", id)))
    }

    pub fn store_mut(&mut self, id: &ArrayId) -> ArrayEngineResult<&mut ArrayStore> {
        self.arrays
            .get_mut(id)
            .ok_or_else(|| ArrayEngineError::UnknownArray(format!("{:?}", id)))
    }

    /// Purge the history of the array named `array_id` below the
    /// system-time ordinal `horizon`.
    ///
    /// Every version a newer version at or below `horizon` supersedes goes.
    /// The version of each cell a read at `horizon` sees stays, so every read
    /// at or above the horizon answers as before. A cell whose version at the
    /// horizon is a tombstone leaves the store entirely. See
    /// [`super::purge::plan`] for the segment-level rule.
    ///
    /// `tenant_id` and `database_id` identify the array's catalog namespace.
    ///
    /// Returns the number of tile-versions dropped. Returns `Ok(0)` when the
    /// array is not open (idempotent — array may have been dropped between
    /// schedule and execution).
    pub fn purge_array_versions_below(
        &mut self,
        tenant_id: nodedb_types::TenantId,
        database_id: nodedb_types::DatabaseId,
        array_id: &str,
        horizon: i64,
    ) -> ArrayEngineResult<u64> {
        let aid = ArrayId::in_database(tenant_id, database_id, array_id);
        // Idempotent: array may not be open on this core.
        if !self.arrays.contains_key(&aid) {
            return Ok(0);
        }

        let plan = {
            let store = self.store(&aid)?;
            super::purge::plan(store, horizon, store.schema())?
        };

        if plan.segment_actions.is_empty() {
            return Ok(0);
        }

        let store = self.store_mut(&aid)?;
        let dropped = super::purge::execute(store, plan)?;
        Ok(dropped)
    }
}

#[cfg(test)]
#[path = "engine_tests.rs"]
mod tests;
