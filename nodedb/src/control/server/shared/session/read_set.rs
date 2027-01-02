// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral transaction read-set capture.
//!
//! Every read a transaction performs is recorded here as one or more
//! [`ReadSetEntry`]s, keyed by the same `(database_id, tenant_id, collection,
//! key)` namespace writes use so that read keys and write keys compare
//! directly. Capture is transport-agnostic: native (the canonical client),
//! pgwire, native direct-ops, and single-node multi-core fan reads all funnel
//! through [`record_read_set`], so no transport silently drops the read-set.
//!
//! A point read that HIT records [`ReadKey::Point`] carrying the row's
//! [`KeyRepr`]; an absent DOCUMENT point read records [`ReadKey::Predicate`]
//! (an unbound key carries no surrogate, and a phantom insert takes a fresh
//! one no point key will name), while an absent KV point read keeps its precise `Point`
//! key (the byte key any future write reuses). A
//! scan / search / aggregate records [`ReadKey::Predicate`] (collection scope
//! — the day-one phantom-safe floor).
//! Absent-key / empty-result reads are recorded too: a "not found" is a
//! validatable phantom observation, not a no-op.
//!
//! An entry carries no version. A read inside a transaction block reads at
//! the block's snapshot ordinal, and COMMIT validates every entry at that
//! ordinal: the transaction commits only when no committed version of what it
//! read has an ordinal above it. A plan-derivation read that pins its own cut
//! records that cut's ordinal on the entry ([`ReadSetEntry::observed_at`]).
//!
//! No validation happens here. The apply of the transaction's writes
//! validates the entries on every replica.

use std::sync::Arc;

use nodedb_cluster::calvin::types::LockKeyWire;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::cluster::calvin::scheduler::lock::LockKey;
use crate::control::planner::calvin::reservation::submit_reserve_read;
use crate::control::server::shared::plan_util::{extract_collection, read_key_of};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, KeyRepr, ReadShards, TenantId, VShardId};

use super::connection::SessionId;
use super::read_tree::ReadTree;
use super::store::SessionStore;

/// Which peer engine served a read. Mirrors the top-level [`PhysicalPlan`]
/// variants one-to-one so the classifier is total and a new engine forces a
/// decision at compile time.
///
/// Defined in `nodedb-types` because it also travels on the replicated Calvin
/// `TxClass` versioned read-set; re-exported here so read-capture call sites
/// keep referring to it by this path.
pub use nodedb_types::calvin::EngineTag;

/// The identity a read observed within a collection.
///
/// `Point` carries the exact row identity for a keyed lookup (per-key OCC
/// validation later). `Predicate` is the coarse, collection-scoped observation
/// for scans / searches / aggregates and for keyed ops whose observation spans
/// more than one row (batch gets, secondary-index equality) — safe against
/// phantoms, never under-approximating. A future refinement can narrow
/// `Predicate` to an index-range signature without a type change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadKey {
    /// A single-row keyed observation.
    Point { repr: ReadPoint },
    /// A collection-scoped predicate observation.
    Predicate,
    /// A secondary-index equality observation on one indexed field, carrying
    /// the canonical stringified index value.
    IndexEq { field: String, value: String },
    /// A secondary-index range observation on one indexed field. `lo`/`hi` are
    /// optional so a one-sided native range is representable; both `None` is
    /// never emitted.
    IndexRange {
        field: String,
        lo: Option<String>,
        hi: Option<String>,
    },
}

/// The row a point read names.
///
/// A graph read records a predicate on each vShard it observed. No point
/// read names an edge, so no read lock or validation home places one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadPoint {
    /// Cross-engine `u32` surrogate of a document or vector row.
    Surrogate(u32),
    /// Raw Key-Value engine key bytes.
    KvKey(Box<[u8]>),
}

impl ReadPoint {
    /// The write-index identity this read validates against.
    pub fn to_key_repr(&self) -> KeyRepr {
        match self {
            ReadPoint::Surrogate(surrogate) => KeyRepr::Surrogate(*surrogate),
            ReadPoint::KvKey(key) => KeyRepr::KvKey(key.clone()),
        }
    }
}

/// One predicate-aware read-set entry. Scoped by `(database_id, tenant_id)`
/// exactly like the write path so two tenants (or databases) never alias.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadSetEntry {
    pub engine: EngineTag,
    pub database_id: DatabaseId,
    pub tenant_id: TenantId,
    pub collection: String,
    pub key: ReadKey,
    /// The ordinal of the cut a read pinned for itself: a plan-derivation
    /// read takes a cut before it reads. `None` for a read at the
    /// transaction block's snapshot.
    pub observed_at: Option<i64>,
    /// The vShard whose apply validates this entry, or `None` for the
    /// collection's own vShard. A cross-shard graph or array read records one
    /// entry per vShard it read, each homed there. A homed entry with an empty
    /// `collection` observed every collection on its vShard.
    pub home: Option<VShardId>,
}

impl ReadSetEntry {
    /// The vShard whose apply validates this entry: its home, else its
    /// collection's vShard. `None` for an unhomed entry whose collection
    /// names no vShard.
    pub fn validation_vshard(&self) -> Option<VShardId> {
        match self.home {
            Some(home) => Some(home),
            None => {
                nodedb_types::CollectionKey::from_qualified_str(self.database_id, &self.collection)
                    .ok()
                    .map(|key| key.vshard())
            }
        }
    }
}

/// The snapshot ordinal a commit validates `reads` at: the lowest of the
/// block's snapshot and every cut a read pinned for itself. A lower ordinal
/// only widens what counts as a change, so no change a read could miss
/// passes.
///
/// `block_snapshot` is `None` outside a transaction block, and for a block
/// that took no snapshot. A read with no cut of its own then has no ordinal
/// to validate at, so the commit is refused.
pub fn read_snapshot_ordinal(
    block_snapshot: Option<i64>,
    reads: &[ReadSetEntry],
) -> crate::Result<Option<i64>> {
    let mut snapshot = block_snapshot;
    for read in reads {
        let observed = match read.observed_at.or(block_snapshot) {
            Some(observed) => observed,
            None => {
                return Err(crate::Error::Internal {
                    detail: format!(
                        "a read of '{}' joined a transaction that holds no snapshot, so the \
                         commit cannot validate it; retry the transaction",
                        read.collection
                    ),
                });
            }
        };
        snapshot = Some(snapshot.map_or(observed, |held| held.min(observed)));
    }
    Ok(snapshot)
}

/// The observed read passed to [`record_read_set`]: the executed plan, the
/// vShards its responding cores reported, and whether a point read hit.
pub struct ReadCapture<'a> {
    pub plan: &'a PhysicalPlan,
    pub read_vshards: &'a ReadShards,
    pub found: bool,
    /// Optional bounded candidate surrogates returned by a document
    /// secondary-index read inside a transaction (`#801`).
    pub read_surrogates: Option<&'a [u32]>,
}

/// Record a completed read into the session's transaction read-set.
///
/// Transport-agnostic: every read post-dispatch seam calls this with the plan
/// that ran and the vShards its cores reported.
///
/// A read of one collection records one entry on the collection's vShard. A
/// read that reported other vShards too records one more entry per other
/// reported vShard, homed there.
///
/// A read that names no collection observed every collection on each vShard
/// it reported. It records one entry per reported vShard, homed there.
///
/// Every read plan nested in `plan` records too, homed the same way: a
/// vector search's prefilter, a join's inputs and bitmap producers. Each
/// keys on its own collection with the read key it records alone.
///
/// Guarded on the connection being inside a transaction block (the session
/// write path drops the entries otherwise), so autocommit reads never touch
/// the read-set. Absent-key / empty-result reads are recorded too — a "not
/// found" is a validatable observation.
///
/// `found` reports whether a point read observed a present row (`true` on a
/// hit, `false` on a miss). It only affects document point reads — an absent
/// document read degrades to a collection-scoped predicate; see [`read_key_of`].
pub async fn record_read_set(
    state: &SharedState,
    sessions: &SessionStore,
    session_id: SessionId,
    tenant_id: TenantId,
    capture: ReadCapture<'_>,
) {
    let ReadCapture {
        plan,
        read_vshards,
        found,
        read_surrogates,
    } = capture;

    let mut key = read_key_of(plan, found);
    let collection = extract_collection(plan)
        .map(String::from)
        .unwrap_or_default();
    // Scope exactly like writes: the caller passes the authenticated
    // `tenant_id` (from the dispatched task / identity), and the database is the
    // session's current database.
    let database_id = sessions
        .get_current_database(session_id)
        .unwrap_or(DatabaseId::DEFAULT);

    let mut entries = ReadTree {
        plan,
        read_vshards,
        found,
        read_surrogates,
        database_id,
        tenant_id,
    }
    .entries();
    if entries.is_empty() {
        return;
    }

    if let Some(narrowed) =
        narrow_pk_predicate_key(state, database_id, tenant_id, plan, &mut entries)
    {
        key = narrowed;
    }

    sessions.record_read_entries(session_id, entries);

    // RESERVE-AT-READ: when an interactive transaction reads a HOT point key,
    // take a sequenced SHARED reservation on it and remember the granted owner on
    // the session so the eventual commit can carry it as `lock_owner`. The
    // reservation is a hint — `is_hot` varies per node, and a failed/absent
    // reservation means the read proceeds under plain OCC. It never
    // changes the read result and never fails the read.

    // Autocommit reads never reserve: there is no transaction to carry the owner.
    if !sessions.is_in_transaction_block(session_id) {
        return;
    }

    // Only single-row point reads are lockable; scans / index / absent-document
    // observations have no single lock key to reserve.
    let Some(lock_key) = lock_key_of_read(&key, &collection) else {
        return;
    };

    // Hotness check — scope the table guard so it drops BEFORE any await.
    let now = std::time::Instant::now();
    let hot = {
        let table = state
            .calvin
            .hot_key_table
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        table.is_hot(&lock_key, now)
    };
    if !hot {
        return;
    }

    // Route the shared reservation to the SAME vshard the commit batch will use
    // for this key (write/commit routing derives the shard identically), so the
    // self-upgrade at commit finds the shared lock on the right scheduler.
    // `collection` is the plan's database-qualified name. A name that does
    // not de-qualify takes no reservation, and the read proceeds under OCC.
    let Ok(collection_key) =
        nodedb_types::CollectionKey::from_qualified_str(database_id, &collection)
    else {
        return;
    };
    let vshard = collection_key.vshard().as_u32();
    // Reuse the transaction's single reservation owner (None on the first hot-key
    // read; the assignment mints it, and `record_reservation` adopts it). Guard
    // dropped inside the accessor — nothing is held across the await below.
    let owner = sessions.current_reservation_owner(session_id);
    let wire_key = lock_key_to_wire(&lock_key);
    match submit_reserve_read(state, wire_key, vshard, owner).await {
        Ok(r) => sessions.record_reservation(session_id, vshard, r),
        Err(e) => {
            tracing::debug!(error = %e, "hot-key read reservation failed; proceeding under OCC");
        }
    }
}

/// Record the reads nested in `capture.plan`, without the plan's own read.
///
/// A distributed read that the coordinator gathered records each gathered
/// collection from its own capture. The plan's nested reads (a vector
/// search's prefilter, a join's bitmap producers) still ran on every
/// responding core, so they record here, homed on the reported vShards.
/// Outside a transaction block the entries are dropped.
pub fn record_nested_read_set(
    sessions: &SessionStore,
    session_id: SessionId,
    tenant_id: TenantId,
    capture: ReadCapture<'_>,
) {
    let database_id = sessions
        .get_current_database(session_id)
        .unwrap_or(DatabaseId::DEFAULT);
    let entries = ReadTree {
        plan: capture.plan,
        read_vshards: capture.read_vshards,
        found: capture.found,
        read_surrogates: None,
        database_id,
        tenant_id,
    }
    .nested_entries();
    sessions.record_read_entries(session_id, entries);
}

/// Map a completed point read (`ReadKey` + collection) to the deterministic CP
/// [`LockKey`] it observed, when the read was a single-row point read
/// (`Surrogate` or `KvKey`). Every other shape (predicate / index-eq /
/// index-range scans, absent document) has no single lock key to reserve.
///
/// `pub(super)` so [`super::hot_key::record_read_set_aborts`] can reuse the
/// same construction instead of duplicating the `KeyRepr` match against a
/// [`ReadSetEntry`]'s `(key, collection)` pair.
pub(super) fn lock_key_of_read(key: &ReadKey, collection: &str) -> Option<LockKey> {
    match key {
        ReadKey::Point {
            repr: ReadPoint::Surrogate(s),
        } => Some(LockKey::Surrogate {
            collection: Arc::from(collection),
            surrogate: *s,
        }),
        ReadKey::Point {
            repr: ReadPoint::KvKey(k),
        } => Some(LockKey::Kv {
            collection: Arc::from(collection),
            key: Arc::from(&**k),
        }),
        _ => None,
    }
}

/// Convert a CP [`LockKey`] into its [`LockKeyWire`] transport twin — the
/// inverse of the scheduler driver's `decode_lock_key`.
fn lock_key_to_wire(key: &LockKey) -> LockKeyWire {
    match key {
        LockKey::Surrogate {
            collection,
            surrogate,
        } => LockKeyWire::Surrogate {
            collection: collection.to_string(),
            surrogate: *surrogate,
        },
        LockKey::Kv { collection, key } => LockKeyWire::Kv {
            collection: collection.to_string(),
            key: key.to_vec(),
        },
        LockKey::Edge {
            collection,
            src,
            dst,
        } => LockKeyWire::Edge {
            collection: collection.to_string(),
            src: *src,
            dst: *dst,
        },
        LockKey::Collection { collection } => LockKeyWire::Collection {
            collection: collection.to_string(),
        },
        LockKey::Unique {
            collection,
            index,
            value,
        } => LockKeyWire::Unique {
            collection: collection.to_string(),
            index: index.to_string(),
            value: value.to_vec(),
        },
    }
}

/// Narrow a collection-scoped `ReadKey::Predicate` for a document
/// `Scan`/`BulkUpdate`/`BulkDelete` whose top-level `AND` filters constrain
/// the collection's single primary-key column by equality (`id = X AND ...`)
/// to `ReadKey::Point { repr: ReadPoint::Surrogate(s) }` when `X` resolves to
/// a bound surrogate (`#760`).
///
/// Leaves `ReadKey::Predicate` intact on miss, non-PK/composite-PK queries,
/// decode errors, or lookup errors so phantom protection never weakens.
fn narrow_pk_predicate_key(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    plan: &PhysicalPlan,
    entries: &mut [ReadSetEntry],
) -> Option<ReadKey> {
    use nodedb_physical::physical_plan::DocumentOp;
    use nodedb_query::scan_filter::FilterOp;

    let (collection, filters) = match plan {
        PhysicalPlan::Document(
            DocumentOp::Scan {
                collection,
                filters,
                ..
            }
            | DocumentOp::BulkUpdate {
                collection,
                filters,
                ..
            }
            | DocumentOp::BulkDelete {
                collection,
                filters,
                ..
            },
        ) if !filters.is_empty() => (collection, filters),
        _ => return None,
    };

    let collection_key =
        nodedb_types::CollectionKey::from_qualified_str(database_id, collection.as_str()).ok()?;
    let declared_pk = state
        .credentials
        .catalog()
        .declared_primary_key(database_id, tenant_id.as_u64(), collection_key.name())
        .ok()?;
    let pk_col = match declared_pk.as_slice() {
        [single] => single.as_str(),
        [] => nodedb_types::DEFAULT_IDENTITY_COLUMN,
        // Composite PK: a single-column equality does not address one row.
        _ => return None,
    };

    let decoded =
        crate::bridge::scan_filter::decode_scan_filters(filters, "read-set pk narrow").ok()?;
    let pk_bytes = decoded.iter().find_map(|f| {
        if f.op != FilterOp::Eq || f.field != pk_col {
            return None;
        }
        scalar_pk_bytes(&f.value)
    })?;

    let surrogate = state
        .surrogate_assigner
        .lookup_bound(collection_key, tenant_id, &pk_bytes)
        .ok()??;
    let narrowed = ReadKey::Point {
        repr: ReadPoint::Surrogate(surrogate.as_u32()),
    };

    let mut matched = false;
    for entry in entries.iter_mut() {
        if entry.home.is_none()
            && entry.collection == collection.as_str()
            && matches!(entry.key, ReadKey::Predicate)
        {
            entry.key = narrowed.clone();
            matched = true;
        }
    }
    matched.then_some(narrowed)
}

fn scalar_pk_bytes(value: &nodedb_types::Value) -> Option<Vec<u8>> {
    use nodedb_types::Value;
    match value {
        Value::String(s) => Some(s.as_bytes().to_vec()),
        Value::Integer(i) => Some(i.to_string().into_bytes()),
        Value::Bool(b) => Some(b.to_string().into_bytes()),
        _ => None,
    }
}

#[cfg(test)]
#[path = "read_set_tests.rs"]
mod tests;
