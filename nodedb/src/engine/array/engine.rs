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
mod tests {
    use super::*;
    use crate::engine::array::test_support::{aid, schema};

    #[test]
    fn open_array_idempotent_for_same_hash() {
        use crate::engine::array::wal::ArrayPutCell;
        use nodedb_array::types::cell_value::value::CellValue;
        use nodedb_array::types::coord::value::CoordValue;
        use tempfile::TempDir;

        let dir = TempDir::new().unwrap();
        let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
        // First open registers the store and a put stamps memtable state.
        e.open_array(aid(), schema(), 0xC0FFEE).unwrap();
        e.put_cells(
            &aid(),
            0,
            vec![ArrayPutCell {
                coord: vec![CoordValue::Int64(4), CoordValue::Int64(4)],
                attrs: vec![CellValue::Int64(99)],
                surrogate: nodedb_types::Surrogate::new(1),
                system_from_ms: 0,
                valid_from_ms: 0,
                valid_until_ms: i64::MAX,
            }],
            1,
        )
        .unwrap();
        // Second open with the same hash must NOT reset state.
        e.open_array(aid(), schema(), 0xC0FFEE).unwrap();
        assert_eq!(
            e.store(&aid()).unwrap().memtable.stats().cell_count,
            1,
            "idempotent re-open must preserve memtable contents"
        );
    }

    /// A reopen with the same hash adopts the new schema, which differs only
    /// in its georef, and keeps the flushed segments readable.
    #[test]
    fn open_array_same_hash_adopts_a_georef_change() {
        use crate::engine::array::test_support::put_one;
        use nodedb_array::schema::{ArrayGeoref, GeoTransform};
        use tempfile::TempDir;

        let dir = TempDir::new().unwrap();
        let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
        e.open_array(aid(), schema(), 0xC0FFEE).unwrap();
        put_one(&mut e, 1, 1, 7, 1);
        e.flush(&aid(), crate::types::replay_stamp::ReplayStamp::through(2))
            .unwrap();

        let georef = ArrayGeoref {
            srid: nodedb_types::geometry::Srid::new(32647).expect("srid"),
            x_dim: 0,
            y_dim: 1,
            transform: Some(GeoTransform([600_000.0, 10.0, 0.0, 700_000.0, 0.0, -10.0])),
        };
        let geo = Arc::new(
            (*schema())
                .clone()
                .with_georef(Some(georef.clone()))
                .unwrap(),
        );
        e.open_array(aid(), geo, 0xC0FFEE).unwrap();
        let store = e.store(&aid()).unwrap();
        assert_eq!(store.schema().georef, Some(georef));
        assert_eq!(store.manifest().segments.len(), 1);
        assert_eq!(store.segments.len(), 1);
    }

    #[test]
    fn open_array_rejects_different_hash() {
        use tempfile::TempDir;
        let dir = TempDir::new().unwrap();
        let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
        e.open_array(aid(), schema(), 0xC0FFEE).unwrap();
        let err = e.open_array(aid(), schema(), 0xDEADBEEF).unwrap_err();
        match err {
            ArrayEngineError::SchemaMismatch { name } => assert_eq!(name, "g"),
            other => panic!("expected SchemaMismatch, got {other:?}"),
        }
    }

    #[test]
    fn staged_drop_purges_without_exposing_stale_data() {
        use tempfile::TempDir;

        let dir = TempDir::new().unwrap();
        let id = aid();
        let mut engine =
            ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
        engine.open_array(id.clone(), schema(), 0xBEEF).unwrap();
        let live = array_dir(dir.path(), &id);
        let tombstone = drop_tombstone_dir(&live);

        engine.stage_drop_array(&id).unwrap();
        assert!(!live.exists());
        assert!(tombstone.exists());
        assert!(engine.open_array(id.clone(), schema(), 0xBEEF).is_err());

        // This is the authorized CREATE retry path after the prior DROP has
        // finalized its catalog deletion but its all-core purge was interrupted.
        engine.purge_finalized_drop_before_open(&id).unwrap();
        engine.open_array(id.clone(), schema(), 0xCAFE).unwrap();
        assert!(live.exists());
        assert!(!tombstone.exists());
    }

    #[test]
    fn reopen_loads_manifest_and_segments() {
        use crate::engine::array::test_support::put_one;
        use tempfile::TempDir;

        let dir = TempDir::new().unwrap();
        let aid = aid();
        {
            let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
            e.open_array(aid.clone(), schema(), 0xBEEF).unwrap();
            put_one(&mut e, 1, 1, 7, 1);
            e.flush(&aid, crate::types::replay_stamp::ReplayStamp::through(2))
                .unwrap();
        }
        let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
        e.open_array(aid.clone(), schema(), 0xBEEF).unwrap();
        let m = e.store(&aid).unwrap().manifest();
        assert_eq!(m.segments.len(), 1);
        assert_eq!(
            m.replay,
            crate::types::replay_stamp::ReplayStamp::through(2)
        );
    }

    /// A rekey moves the flushed store under the target identity, which
    /// then opens with every segment. A replayed rekey is a no-op.
    #[test]
    fn rekey_moves_the_store_to_the_target_identity() {
        use crate::engine::array::test_support::put_one;
        use tempfile::TempDir;

        let dir = TempDir::new().unwrap();
        let from = aid();
        let to = ArrayId::in_database(
            from.tenant_id,
            nodedb_types::DatabaseId::new(from.database_id.as_u64() + 1),
            &from.name,
        );
        let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
        e.open_array(from.clone(), schema(), 0xBEEF).unwrap();
        put_one(&mut e, 1, 1, 7, 1);
        e.flush(&from, crate::types::replay_stamp::ReplayStamp::through(2))
            .unwrap();

        e.rekey_array(&from, &to).unwrap();
        assert!(!e.is_open(&from));
        assert!(!array_dir(dir.path(), &from).exists());
        e.rekey_array(&from, &to).unwrap();

        e.open_array(to.clone(), schema(), 0xBEEF).unwrap();
        assert_eq!(e.store(&to).unwrap().manifest().segments.len(), 1);
    }

    #[test]
    fn rekey_recovers_after_crash_between_rename_and_write_dir_key() {
        use crate::engine::array::test_support::put_one;
        use tempfile::TempDir;

        let dir = TempDir::new().unwrap();
        let from = aid();
        let to = ArrayId::in_database(
            from.tenant_id,
            nodedb_types::DatabaseId::new(from.database_id.as_u64() + 1),
            &from.name,
        );
        {
            let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
            e.open_array(from.clone(), schema(), 0xBEEF).unwrap();
            put_one(&mut e, 1, 1, 7, 1);
            e.flush(&from, crate::types::replay_stamp::ReplayStamp::through(2))
                .unwrap();
        }

        // Simulate a crash after `rename(&source, &target)` and before `write_dir_key(&target, to)`.
        let source = array_dir(dir.path(), &from);
        let target = array_dir(dir.path(), &to);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::rename(&source, &target).unwrap();
        assert_eq!(read_dir_key(&target).unwrap(), Some(from.clone()));

        let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
        assert!(
            e.open_array(to.clone(), schema(), 0xBEEF).is_err(),
            "stale KEY == from wedges open_array(to) before recovery"
        );

        e.rekey_array(&from, &to).unwrap();
        assert_eq!(read_dir_key(&target).unwrap(), Some(to.clone()));
        e.open_array(to.clone(), schema(), 0xBEEF).unwrap();
        assert_eq!(e.store(&to).unwrap().manifest().segments.len(), 1);

        // An unrelated target holding a third array's key must be refused, not clobbered.
        let other = ArrayId::in_database(
            from.tenant_id,
            nodedb_types::DatabaseId::new(from.database_id.as_u64() + 2),
            "other",
        );
        let other_target = array_dir(dir.path(), &other);
        e.open_array(other.clone(), schema(), 0xBEEF).unwrap();
        assert!(e.rekey_array(&to, &other).is_err());
        assert_eq!(read_dir_key(&other_target).unwrap(), Some(other));
    }
}
