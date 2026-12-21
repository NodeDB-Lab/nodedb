// SPDX-License-Identifier: BUSL-1.1

//! Expansion and decoding helpers for the Calvin scheduler driver.

use std::collections::BTreeMap;
use std::sync::Arc;

use nodedb_cluster::calvin::types::{
    EngineKeySet, HomedPair, LockKeyWire, SequencedTxn, TxnIdWire,
};

use crate::control::cluster::calvin::scheduler::lock_manager::{LockKey, LockMode, TxnId};
use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_physical::physical_plan::wire as plan_wire;

impl From<TxnIdWire> for TxnId {
    fn from(wire: TxnIdWire) -> Self {
        TxnId::new(wire.epoch, wire.position)
    }
}

/// Decode a [`LockKeyWire`] transport twin into the real scheduler-side
/// [`LockKey`]. Mirrors the field shapes of [`expand_rw_set`]'s per-engine key
/// construction (interned `Arc<str>` / `Arc<[u8]>` for cheap clones).
pub(super) fn decode_lock_key(wire: &LockKeyWire) -> LockKey {
    match wire {
        LockKeyWire::Surrogate {
            collection,
            surrogate,
        } => LockKey::Surrogate {
            collection: Arc::from(collection.as_str()),
            surrogate: *surrogate,
        },
        LockKeyWire::Kv { collection, key } => LockKey::Kv {
            collection: Arc::from(collection.as_str()),
            key: Arc::from(key.as_slice()),
        },
        LockKeyWire::Edge {
            collection,
            src,
            dst,
        } => LockKey::Edge {
            collection: Arc::from(collection.as_str()),
            src: *src,
            dst: *dst,
        },
        LockKeyWire::Collection { collection } => LockKey::Collection {
            collection: Arc::from(collection.as_str()),
        },
        LockKeyWire::Unique {
            collection,
            index,
            value,
        } => LockKey::Unique {
            collection: Arc::from(collection.as_str()),
            index: Arc::from(index.as_str()),
            value: Arc::from(value.as_slice()),
        },
    }
}

/// The lock table a key expansion is for.
///
/// Graph lock pairs and explicit-vShard [`EngineKeySet::Collection`] entries
/// read the site. Every other key set locks on every participant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LockSite {
    /// The lock table of one vShard: it locks the pairs homed on it.
    On(u32),
    /// A lock table that sees the whole request: it locks every pair.
    Everywhere,
}

/// Expand the read set and write set of a sequenced transaction into the
/// moded lock request the scheduler acquires at `site`.
///
/// - A write row key (surrogate, KV key, edge pair, UNIQUE value) is
///   `Exclusive`, and its collection key is `Intent`.
/// - A write [`EngineKeySet::Collection`] and a write array are `Exclusive`
///   on the collection key.
/// - A read row key is `Shared`, and its collection key is `IntentShared`.
/// - A read [`EngineKeySet::Collection`] and a read array are `Shared` on the
///   collection key.
///
/// A graph pair is requested only at the site its home names. A key
/// named twice takes the merged mode (see [`LockMode::merge`]).
pub(crate) fn expand_rw_set(txn: &SequencedTxn, site: LockSite) -> BTreeMap<LockKey, LockMode> {
    let mut keys = BTreeMap::new();
    for ks in &txn.tx_class.read_set.0 {
        add_key_set(&mut keys, ks, Access::Read, site);
    }
    for ks in &txn.tx_class.write_set.0 {
        add_key_set(&mut keys, ks, Access::Write, site);
    }
    keys
}

/// Expand write key sets alone into the moded lock request a transaction of
/// those writes takes, by the rules of [`expand_rw_set`]. The
/// write-admission gate locks an autocommit write with it, so the write and
/// a Calvin transaction of the same plan take the same keys. The gate's
/// write has one home, so its one table locks every pair.
pub(crate) fn expand_write_key_sets(sets: &[EngineKeySet]) -> BTreeMap<LockKey, LockMode> {
    let mut keys = BTreeMap::new();
    for ks in sets {
        add_key_set(&mut keys, ks, Access::Write, LockSite::Everywhere);
    }
    keys
}

/// The graph lock pairs `site` locks from the sorted `edges`.
///
/// `On(v)` yields every `home: None` pair, then the run homed on `v`.
/// `Everywhere` yields every pair. The slice is sorted by `(home, pair)`,
/// so the `None` entries lead and each home is one run.
fn pairs_on(edges: &[HomedPair], site: LockSite) -> impl Iterator<Item = (u32, u32)> + '_ {
    let (everywhere, own): (&[HomedPair], &[HomedPair]) = match site {
        LockSite::Everywhere => (edges, &[]),
        LockSite::On(vshard) => {
            let home = Some(vshard);
            let unhomed_end = edges.partition_point(|p| p.home.is_none());
            let run_start = edges.partition_point(|p| p.home < home);
            let run_end = edges.partition_point(|p| p.home <= home);
            (&edges[..unhomed_end], &edges[run_start..run_end])
        }
    };
    everywhere.iter().chain(own).map(|p| p.pair)
}

/// Whether a key set comes from a read set or a write set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Access {
    Read,
    Write,
}

impl Access {
    /// The mode of a row key, and of a whole-collection key set.
    fn row_mode(self) -> LockMode {
        match self {
            Access::Read => LockMode::Shared,
            Access::Write => LockMode::Exclusive,
        }
    }

    /// The mode a row key announces on its collection key.
    fn announce_mode(self) -> LockMode {
        match self {
            Access::Read => LockMode::IntentShared,
            Access::Write => LockMode::Intent,
        }
    }
}

/// The key that names every row of one vShard's lock table: a collection
/// key with no collection name, which no real collection takes.
///
/// A read with no collection (one home of a cross-shard graph read) reads
/// every row of its home vShard, and its commit validates it against the
/// vShard's newest version. It holds this key `Shared` on its home. A
/// session commit's redo holds it `Intent` on its vShard
/// (`write_admission::admission_keys`). So the redo waits until every
/// pending transaction that read its vShard whole installed, and a
/// transaction that reads the vShard whole waits until every admitted redo
/// there reached its core. Neither installs between the other's validation
/// and its install.
pub(crate) fn vshard_key() -> LockKey {
    LockKey::Collection {
        collection: Arc::from(""),
    }
}

/// Whether a read of no collection, `ks`, reads the vShard of `site`: its
/// home, or any vShard when the set names no home.
fn reads_vshard_at(ks: &EngineKeySet, site: LockSite) -> bool {
    let LockSite::On(vshard) = site else {
        return true;
    };
    match ks {
        EngineKeySet::Edge { home_vshards, .. } => {
            home_vshards.is_empty() || home_vshards.as_slice().contains(&vshard)
        }
        EngineKeySet::Document { .. }
        | EngineKeySet::Vector { .. }
        | EngineKeySet::Kv { .. }
        | EngineKeySet::Unique { .. }
        | EngineKeySet::Array { .. }
        | EngineKeySet::Collection { .. } => true,
    }
}

/// Add the keys of `ks` to `keys` for `access` at `site`.
fn add_key_set(
    keys: &mut BTreeMap<LockKey, LockMode>,
    ks: &EngineKeySet,
    access: Access,
    site: LockSite,
) {
    // A read of no collection reads its whole home vShard (see
    // `vshard_key`). Every other participant only announces it.
    if access == Access::Read && ks.collection().is_empty() {
        let mode = if reads_vshard_at(ks, site) {
            LockMode::Shared
        } else {
            LockMode::IntentShared
        };
        request(keys, vshard_key(), mode);
        return;
    }
    let row_mode = access.row_mode();
    let coll: Arc<str> = Arc::from(ks.collection());
    let whole = LockKey::Collection {
        collection: Arc::clone(&coll),
    };
    match ks {
        EngineKeySet::Document { surrogates, .. } | EngineKeySet::Vector { surrogates, .. } => {
            for &surrogate in surrogates.iter() {
                let key = LockKey::Surrogate {
                    collection: Arc::clone(&coll),
                    surrogate,
                };
                request(keys, key, row_mode);
            }
        }
        EngineKeySet::Kv { keys: kv_keys, .. } => {
            for k in kv_keys.iter() {
                let key = LockKey::Kv {
                    collection: Arc::clone(&coll),
                    key: Arc::from(k.as_slice()),
                };
                request(keys, key, row_mode);
            }
        }
        // A graph pair locks on its home only. A pair with no home locks on
        // every participant, as do the other key sets.
        EngineKeySet::Edge { edges, .. } => {
            for (src, dst) in pairs_on(edges.as_slice(), site) {
                let key = LockKey::Edge {
                    collection: Arc::clone(&coll),
                    src,
                    dst,
                };
                request(keys, key, row_mode);
            }
        }
        EngineKeySet::Unique { index, values, .. } => {
            let index: Arc<str> = Arc::from(index.as_str());
            for value in values.iter() {
                let key = LockKey::Unique {
                    collection: Arc::clone(&coll),
                    index: Arc::clone(&index),
                    value: Arc::from(value.as_slice()),
                };
                request(keys, key, row_mode);
            }
        }
        // Each participating vShard's lock table holds the whole array on
        // that vShard. A whole-collection key set locks on every participant
        // when `vshards` is empty, or only on the named vShards otherwise.
        EngineKeySet::Array { .. } => {
            request(keys, whole, row_mode);
            return;
        }
        EngineKeySet::Collection { vshards, .. } => {
            if !vshards.is_empty()
                && matches!(site, LockSite::On(v) if !vshards.as_slice().contains(&v))
            {
                return;
            }
            request(keys, whole, row_mode);
            return;
        }
    }
    // A row key announces itself on its collection, so a collection-wide
    // writer orders against every row reader and writer of the collection,
    // and a predicate reader orders against every row writer.
    request(keys, whole, access.announce_mode());
}

/// Request `key` in `mode`, merged with any mode already requested for it.
fn request(keys: &mut BTreeMap<LockKey, LockMode>, key: LockKey, mode: LockMode) {
    keys.entry(key)
        .and_modify(|held| *held = held.merge(mode))
        .or_insert(mode);
}

/// Decode a `Vec<PhysicalPlan>` from the opaque plan bytes stored in a
/// `TxClass`.
pub(super) fn decode_plans(plan_bytes: &[u8]) -> crate::Result<Vec<PhysicalPlan>> {
    plan_wire::decode_batch(plan_bytes).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("plan decode: {e}"),
    })
}

#[cfg(test)]
#[path = "helpers_tests.rs"]
mod tests;
