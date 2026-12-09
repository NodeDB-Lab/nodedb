//! KvEngine struct definition and construction.

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_types::{DatabaseId, OrdinalClock};

use crate::engine::kv::expiry_wheel::ExpiryWheel;
use crate::engine::kv::hash_table::KvHashTable;
use crate::engine::kv::index::KvIndexSet;

use super::memory::KvMemory;
use super::write_scope::KvWriteScope;

/// A table key that already names a different (database, tenant, collection).
/// The engine refuses the second identity, so one table never serves two
/// databases, tenants, or collections.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "KV table key of '{collection}' (database {database_id}, tenant {tenant_id}) is already held \
     by '{held_collection}' (database {held_database_id}, tenant {held_tenant_id}); the second \
     identity is refused"
)]
pub struct KvIdentityConflict {
    pub database_id: u64,
    pub tenant_id: u64,
    pub collection: String,
    pub held_database_id: u64,
    pub held_tenant_id: u64,
    pub held_collection: String,
}

/// Result of a KV SCAN operation: `(entries, next_cursor_bytes)`.
///
/// Each entry is `(key_bytes, value_bytes)`. `next_cursor` is empty
/// when the scan is complete, otherwise an opaque cursor for continuation.
pub type ScanResult = (Vec<(Vec<u8>, Vec<u8>)>, Vec<u8>);

/// Per-core KV engine.
///
/// Owns a hash table per collection and a shared expiry wheel.
/// Dispatched from the Data Plane executor via `PhysicalPlan::Kv(KvOp)`.
pub struct KvEngine {
    /// Per-collection hash tables. Key: hash of "{database_id}:{tenant_id}:{collection}".
    pub(crate) tables: HashMap<u64, KvHashTable>,
    /// Per-collection secondary index sets. Key: hash of "{database_id}:{tenant_id}:{collection}".
    pub(crate) indexes: HashMap<u64, KvIndexSet>,
    /// Reverse mapping: hash → tenant_id. Enables tenant purge without
    /// reversing the FxHash. Maintained in sync with `tables`.
    pub(crate) hash_to_tenant: HashMap<u64, u64>,
    /// Reverse mapping: hash → database. The memory governor charges each
    /// table under this database. Maintained in sync with `hash_to_tenant`.
    pub(in crate::engine::kv) hash_to_database: HashMap<u64, DatabaseId>,
    /// Reverse mapping: hash → collection name. Enables snapshot export
    /// to include human-readable collection names (FxHash is not reversible).
    pub(crate) hash_to_collection: HashMap<u64, String>,
    /// Shared expiry wheel across all collections on this core.
    pub(in crate::engine::kv) expiry: ExpiryWheel,
    /// Expired entries the wheel handed out and no reap applied yet, as
    /// `(composite key, expire_at_ms)`. A core never reaps on its own: the
    /// data group's leader proposes each one, and every replica's apply
    /// removes it (`expiry_due`).
    pub(in crate::engine::kv) due: std::collections::BTreeSet<(Vec<u8>, u64)>,
    /// Default tuning parameters for new collections.
    pub(in crate::engine::kv) default_capacity: usize,
    pub(in crate::engine::kv) load_factor_threshold: f32,
    pub(in crate::engine::kv) rehash_batch_size: usize,
    pub(in crate::engine::kv) inline_threshold: usize,
    /// Governor charges for every table's resident bytes, history included.
    pub(in crate::engine::kv) memory: KvMemory,
    /// The system-time clock a write draws its ordinal from when no apply
    /// scope fixes one. The Data Plane core shares its clock here.
    pub(in crate::engine::kv) clock: Arc<OrdinalClock>,
    /// The apply scope the current write belongs to. See `write_scope.rs`.
    pub(in crate::engine::kv) write_scope: KvWriteScope,
    /// Sorted index manager: order-statistic trees for leaderboard-style queries.
    pub(in crate::engine::kv) sorted_indexes: crate::engine::kv::sorted_index::SortedIndexManager,
    /// Per-table write epoch, bumped on every row mutation. Key: same
    /// `table_key` hash as `tables`. Read by the Data Plane aggregate result
    /// cache (`write_epoch`) to detect a KV write since a cached result was
    /// computed — see `engine/write_epoch.rs` for the single bump chokepoint.
    pub(in crate::engine::kv) write_epochs: HashMap<u64, u64>,
}

impl KvEngine {
    /// Create a new KV engine with the given tuning parameters.
    pub fn new(
        now_ms: u64,
        default_capacity: usize,
        load_factor_threshold: f32,
        rehash_batch_size: usize,
        inline_threshold: usize,
        expiry_tick_ms: u64,
        expiry_reap_budget: usize,
    ) -> Self {
        Self {
            tables: HashMap::new(),
            indexes: HashMap::new(),
            hash_to_tenant: HashMap::new(),
            hash_to_database: HashMap::new(),
            hash_to_collection: HashMap::new(),
            expiry: ExpiryWheel::new(now_ms, expiry_tick_ms, expiry_reap_budget),
            due: std::collections::BTreeSet::new(),
            default_capacity,
            load_factor_threshold,
            rehash_batch_size,
            inline_threshold,
            memory: KvMemory::default(),
            clock: Arc::new(OrdinalClock::new()),
            write_scope: KvWriteScope::Closed,
            sorted_indexes: crate::engine::kv::sorted_index::SortedIndexManager::new(),
            write_epochs: HashMap::new(),
        }
    }

    /// Create a KV engine from `KvTuning` config.
    pub fn from_tuning(now_ms: u64, tuning: &nodedb_types::config::tuning::KvTuning) -> Self {
        Self::new(
            now_ms,
            tuning.default_capacity,
            tuning.rehash_load_factor,
            tuning.rehash_batch_size,
            tuning.default_inline_threshold,
            tuning.expiry_tick_ms,
            tuning.expiry_reap_budget,
        )
    }

    /// Check that `tkey` is either unclaimed or already bound to
    /// `(database_id, tenant_id, collection)`.
    pub fn check_collection_identity(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
    ) -> Result<(), KvIdentityConflict> {
        let tkey = super::super::engine_helpers::table_key(database_id, tenant_id, collection);
        self.check_table_identity(tkey, database_id, tenant_id, collection)
    }

    pub(in crate::engine::kv) fn check_table_identity(
        &self,
        tkey: u64,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
    ) -> Result<(), KvIdentityConflict> {
        let Some(held_tenant) = self.hash_to_tenant.get(&tkey).copied() else {
            return Ok(());
        };
        let held_database = self
            .hash_to_database
            .get(&tkey)
            .map(|d| d.as_u64())
            .unwrap_or_default();
        let held_collection = self
            .hash_to_collection
            .get(&tkey)
            .map(String::as_str)
            .unwrap_or_default();
        if held_tenant != tenant_id || held_database != database_id || held_collection != collection
        {
            return Err(KvIdentityConflict {
                database_id,
                tenant_id,
                collection: collection.to_owned(),
                held_database_id: held_database,
                held_tenant_id: held_tenant,
                held_collection: held_collection.to_owned(),
            });
        }
        Ok(())
    }

    /// True when `tkey` is unclaimed or belongs to `(database_id, tenant_id, collection)`.
    pub(in crate::engine::kv) fn table_identity_matches(
        &self,
        tkey: u64,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
    ) -> bool {
        self.check_table_identity(tkey, database_id, tenant_id, collection)
            .is_ok()
    }

    /// Record `tkey`'s database, tenant and collection name in the reverse
    /// maps. The first registration of a table key wins; a second identity
    /// for the same `tkey` is refused.
    pub(in crate::engine::kv) fn register_table_identity(
        &mut self,
        tkey: u64,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
    ) -> Result<(), KvIdentityConflict> {
        self.check_table_identity(tkey, database_id, tenant_id, collection)?;
        self.hash_to_database
            .entry(tkey)
            .or_insert(DatabaseId::new(database_id));
        self.hash_to_tenant.entry(tkey).or_insert(tenant_id);
        self.hash_to_collection
            .entry(tkey)
            .or_insert_with(|| collection.to_string());
        Ok(())
    }

    /// Seed a conflicting table identity directly at `colliding_*`'s table key
    /// so tests can deterministically exercise hash-collision paths.
    #[cfg(test)]
    pub(crate) fn seed_conflicting_identity_for_test(
        &mut self,
        colliding_database_id: u64,
        colliding_tenant_id: u64,
        colliding_collection: &str,
        held_database_id: u64,
        held_tenant_id: u64,
        held_collection: &str,
    ) -> u64 {
        let tkey = super::super::engine_helpers::table_key(
            colliding_database_id,
            colliding_tenant_id,
            colliding_collection,
        );
        self.hash_to_database
            .insert(tkey, DatabaseId::new(held_database_id));
        self.hash_to_tenant.insert(tkey, held_tenant_id);
        self.hash_to_collection
            .insert(tkey, held_collection.to_string());
        self.tables.entry(tkey).or_insert_with(|| {
            KvHashTable::new(
                self.default_capacity,
                self.load_factor_threshold,
                self.rehash_batch_size,
                self.inline_threshold,
            )
        });
        tkey
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::Surrogate;

    use super::*;
    use crate::engine::kv::sorted_index::key::{SortColumn, SortDirection, SortKeyEncoder};
    use crate::engine::kv::sorted_index::manager::SortedIndexDef;
    use crate::engine::kv::sorted_index::window::WindowConfig;
    use crate::engine::kv::{
        KvBatchPutParams, KvEntryImage, KvKeyRef, KvPutParams, KvRewriteParams, KvWriteRefusal,
        RegisterIndexParams,
    };

    const NOW: u64 = 10_000;

    fn make_engine() -> KvEngine {
        KvEngine::new(NOW, 16, 0.75, 4, 64, 1000, 1024)
    }

    fn seed_held_with_conflict(e: &mut KvEngine) -> KvIdentityConflict {
        let doc = nodedb_types::json_to_msgpack(&serde_json::json!({
            "region": "us",
            "score": 100,
            "player_id": "k",
        }))
        .expect("encode row");
        e.put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "victim",
            key: b"k",
            value: &doc,
            ttl_ms: 60_000,
            now_ms: NOW,
            surrogate: Surrogate::new(11),
        })
        .expect("seed victim");
        e.register_index(RegisterIndexParams {
            database_id: 0,
            tenant_id: 1,
            collection: "victim",
            field: "region",
            field_position: 0,
            backfill: true,
            now_ms: NOW,
        })
        .expect("seed index");
        e.seed_conflicting_identity_for_test(0, 2, "colliding", 0, 1, "victim");
        KvIdentityConflict {
            database_id: 0,
            tenant_id: 2,
            collection: "colliding".into(),
            held_database_id: 0,
            held_tenant_id: 1,
            held_collection: "victim".into(),
        }
    }

    #[test]
    fn write_and_restore_paths_propagate_kv_identity_conflict() {
        let mut e = make_engine();
        let expected = seed_held_with_conflict(&mut e);

        let put_err = e
            .put(KvPutParams {
                database_id: 0,
                tenant_id: 2,
                collection: "colliding",
                key: b"k",
                value: b"tamper",
                ttl_ms: 0,
                now_ms: NOW,
                surrogate: Surrogate::new(22),
            })
            .expect_err("put conflict");
        assert_eq!(put_err, KvWriteRefusal::IdentityConflict(expected.clone()));

        let batch_err = e
            .batch_put(KvBatchPutParams {
                database_id: 0,
                tenant_id: 2,
                collection: "colliding",
                entries: &[],
                entry_ttls_ms: &[],
                now_ms: NOW,
                surrogates: &[],
            })
            .expect_err("empty batch conflict");
        assert_eq!(
            batch_err,
            KvWriteRefusal::IdentityConflict(expected.clone())
        );

        let rewrite_err = e
            .rewrite_with_absolute_expiry(
                KvRewriteParams {
                    database_id: 0,
                    tenant_id: 2,
                    collection: "colliding",
                    key: b"k",
                    value: b"tamper",
                    ttl_ms: 0,
                    now_ms: NOW,
                },
                0,
            )
            .expect_err("rewrite conflict");
        assert_eq!(
            rewrite_err,
            KvWriteRefusal::IdentityConflict(expected.clone())
        );

        let undo_err = e
            .restore_key_version(
                KvKeyRef {
                    database_id: 0,
                    tenant_id: 2,
                    collection: "colliding",
                    key: b"k",
                },
                Some(&KvEntryImage {
                    value: b"prior".to_vec(),
                    expire_at_ms: 0,
                    surrogate: Surrogate::new(22),
                    sys_from: 5,
                }),
            )
            .expect_err("restore_key_version conflict");
        assert_eq!(undo_err, KvWriteRefusal::IdentityConflict(expected.clone()));

        assert_eq!(
            e.register_index(RegisterIndexParams {
                database_id: 0,
                tenant_id: 2,
                collection: "colliding",
                field: "f",
                field_position: 0,
                backfill: true,
                now_ms: NOW,
            }),
            Err(expected.clone())
        );
        assert_eq!(
            e.register_sorted_index(
                0,
                2,
                "colliding",
                SortedIndexDef {
                    name: "lb".into(),
                    collection: "colliding".into(),
                    key_column: "player_id".into(),
                    encoder: SortKeyEncoder::new(vec![SortColumn {
                        name: "score".into(),
                        direction: SortDirection::Desc,
                    }]),
                    window: WindowConfig::none(),
                },
            ),
            Err(expected)
        );

        // Victim tenant's table and metadata remain completely intact.
        assert!(e.get(0, 1, "victim", b"k", NOW).is_some());
        assert!(e.has_collection(0, 1, "victim"));
        assert_eq!(e.index_count(0, 1, "victim"), 1);
    }

    #[test]
    fn read_and_delete_paths_do_not_access_or_mutate_colliding_identity() {
        let mut e = make_engine();
        let conflict = seed_held_with_conflict(&mut e);
        assert_eq!(conflict.held_collection, "victim");

        assert!(e.get(0, 2, "colliding", b"k", NOW).is_none());
        assert!(e.export_snapshot(0, 2, "colliding").is_none());
        assert!(e.key_history(0, 2, "colliding", b"k").is_empty());
        assert!(e.key_newest_ordinal(0, 2, "colliding", b"k").is_none());
        assert_eq!(e.collection_len(0, 2, "colliding"), 0);
        assert_eq!(e.collection_mem_usage(0, 2, "colliding"), 0);
        assert!(!e.has_indexes(0, 2, "colliding"));
        assert_eq!(e.index_count(0, 2, "colliding"), 0);
        assert!(
            e.index_lookup_eq(
                0,
                2,
                "colliding",
                "region",
                &nodedb_types::Value::String("us".into())
            )
            .is_empty()
        );
        assert!(!e.has_sorted_indexes(0, 2, "colliding"));
        assert!(!e.has_collection(0, 2, "colliding"));
        assert!(
            e.collection_rows_at(0, 2, "colliding", NOW as i64)
                .is_empty()
        );
        assert!(e.collection_rows(0, 2, "colliding", NOW).is_empty());

        // Non-returning mutation ops return 0/false and leave victim intact.
        assert_eq!(e.delete(0, 2, "colliding", &[b"k".to_vec()], NOW), 0);
        assert!(!e.expire(0, 2, "colliding", b"k", 100, NOW));
        assert!(!e.persist(0, 2, "colliding", b"k"));
        assert!(!e.end_live_row_at(0, 2, "colliding", b"k", 999));
        assert_eq!(e.drop_index(0, 2, "colliding", "region"), 0);
        assert_eq!(e.truncate(0, 2, "colliding"), 0);
        assert_eq!(e.purge_collection(0, 2, "colliding"), 0);

        assert!(e.get(0, 1, "victim", b"k", NOW).is_some());
        assert!(e.has_collection(0, 1, "victim"));
        assert_eq!(e.index_count(0, 1, "victim"), 1);
    }
}
