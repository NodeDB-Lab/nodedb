// SPDX-License-Identifier: BUSL-1.1

//! Per-connection DDL transaction buffer.
//!
//! When a connection session is inside a `BEGIN` block and executes DDL
//! statements (CREATE, DROP, ALTER), the `propose_catalog_entry`
//! path checks this buffer. If the buffer is active (non-None), the
//! entry is pushed into it instead of being proposed immediately.
//!
//! On `COMMIT`, the `ddl_flush` module drains the buffer as one atomic
//! batch, so either all DDL in the transaction commits or none does.
//!
//! On `ROLLBACK`, the buffer is cleared without proposing.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, HashSet};

use crate::control::catalog_entry::CatalogEntry;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::catalog::SystemCatalog;

use super::audit_context::AuditCtx;
use super::create_guard::CreateGuard;
use super::ddl_effect::DeferredDdlEffect;

type CollectionKey = (u64, u64, String);

fn collection_key(
    database_id: nodedb_types::DatabaseId,
    tenant_id: u64,
    name: &str,
) -> CollectionKey {
    (database_id.as_u64(), tenant_id, name.to_string())
}

/// One buffered DDL statement plus statement-time audit context and deferred
/// COMMIT-time engine effects.
#[derive(Debug, Clone)]
pub struct BufferedDdl {
    pub entry: CatalogEntry,
    pub audit: Option<AuditCtx>,
    pub effects: Vec<DeferredDdlEffect>,
    /// True when this entry came from a plain `CREATE COLLECTION` /
    /// `CREATE TABLE` (without `IF NOT EXISTS` and not replacing a dropped
    /// collection). At COMMIT, `ddl_flush::reserve_buffered` rejects it with
    /// SQLSTATE `42P07` if the collection already exists in the committed
    /// catalog without a preceding drop in the same batch.
    pub create_must_be_absent: bool,
    /// The name check COMMIT repeats for a create, set by
    /// [`attach_create_guard`].
    pub guard: Option<CreateGuard>,
    /// The committed record the entry targets, as its statement left it. Set
    /// by [`observe_targets`].
    pub seen: Option<Option<Vec<u8>>>,
}

/// Unstamped DDL entries buffered during a transaction.
pub type DdlBuffer = Vec<BufferedDdl>;

fn with_slot<T>(default: T, f: impl FnOnce(&RefCell<Option<DdlBuffer>>) -> T) -> T {
    super::conn_scope::with_scope(default, |scope| f(&scope.ddl_buffer))
}

fn with_slots<T>(
    default: T,
    f: impl FnOnce(
        &RefCell<Option<DdlBuffer>>,
        &RefCell<HashMap<CollectionKey, StoredCollection>>,
        &RefCell<HashSet<CollectionKey>>,
    ) -> T,
) -> T {
    super::conn_scope::with_scope(default, |scope| {
        f(
            &scope.ddl_buffer,
            &scope.pending_local_registrations,
            &scope.flushed_local_registrations,
        )
    })
}

/// Activate the DDL buffer for the current connection.
pub fn activate() {
    with_slots((), |b, pending, flushed| {
        let mut guard = b.borrow_mut();
        if guard.is_none() {
            *guard = Some(Vec::new());
            pending.borrow_mut().clear();
            flushed.borrow_mut().clear();
        }
    });
}

/// Buffer an unstamped DDL entry, returning `false` when no buffer is active.
/// Keeps any pending local registration overlay up to date with the latest
/// `StoredCollection` (or removes it on deactivate/purge).
pub fn try_buffer(entry: CatalogEntry) -> bool {
    with_slots(false, |b, pending, _flushed| {
        let mut guard = b.borrow_mut();
        let Some(buf) = guard.as_mut() else {
            return false;
        };
        let mut pending = pending.borrow_mut();
        if !pending.is_empty() {
            match &entry {
                CatalogEntry::PutCollection(stored)
                | CatalogEntry::PutCollectionIfAbsent(stored) => {
                    let key = collection_key(stored.database_id, stored.tenant_id, &stored.name);
                    if let Some(slot) = pending.get_mut(&key) {
                        *slot = (**stored).clone();
                    }
                }
                CatalogEntry::DeactivateCollection {
                    database_id,
                    tenant_id,
                    name,
                    ..
                }
                | CatalogEntry::PurgeCollection {
                    database_id,
                    tenant_id,
                    name,
                    ..
                } => {
                    pending.remove(&(*database_id, *tenant_id, name.clone()));
                }
                _ => {}
            }
        }
        buf.push(BufferedDdl {
            entry,
            audit: super::audit_context::current(),
            effects: Vec::new(),
            create_must_be_absent: false,
            guard: None,
            seen: None,
        });
        true
    })
}

/// Mark the most recently buffered `PutCollection` entry for
/// `(database_id, tenant_id, name)` as a create that must fail at COMMIT with
/// SQLSTATE `42P07` if the collection already exists.
pub fn mark_collection_create_must_be_absent(
    database_id: nodedb_types::DatabaseId,
    tenant_id: u64,
    name: &str,
) {
    with_slot((), |b| {
        let mut guard = b.borrow_mut();
        let Some(buf) = guard.as_mut() else {
            return;
        };
        if let Some(item) = buf.iter_mut().rev().find(|item| {
            matches!(
                &item.entry,
                CatalogEntry::PutCollection(stored)
                    if stored.database_id == database_id
                        && stored.tenant_id == tenant_id
                        && stored.name == name
            )
        }) {
            item.create_must_be_absent = true;
        }
    });
}

/// Attach an engine side effect to the entry buffered last, to run at
/// COMMIT. Returns `false` when no buffer is active or it holds no entry: the
/// caller then runs the effect at once.
pub fn defer_effect(effect: DeferredDdlEffect) -> bool {
    with_slot(false, |b| {
        let mut guard = b.borrow_mut();
        match guard.as_mut().and_then(|buf| buf.last_mut()) {
            Some(last) => {
                last.effects.push(effect);
                true
            }
            None => false,
        }
    })
}

/// Attach `guard` to the entry `from_end` places before the end of the
/// buffer, counting the last entry as `1`. A create that buffered a batch
/// passes the batch length, which names its first entry. Returns `false`
/// when no buffer is active or it holds fewer entries.
pub fn attach_create_guard(from_end: usize, guard: CreateGuard) -> bool {
    with_slot(false, |b| {
        let mut guard_slot = b.borrow_mut();
        let Some(buf) = guard_slot.as_mut() else {
            return false;
        };
        match buf.len().checked_sub(from_end) {
            Some(index) if from_end > 0 => {
                buf[index].guard = Some(guard);
                true
            }
            _ => false,
        }
    })
}

/// Record the committed target of every entry buffered without one.
pub fn observe_targets(catalog: &SystemCatalog) -> crate::Result<()> {
    let pending: Vec<(usize, CatalogEntry)> = with_slot(Vec::new(), |b| {
        b.borrow()
            .iter()
            .flatten()
            .enumerate()
            .filter(|(_, item)| item.seen.is_none())
            .map(|(at, item)| (at, item.entry.clone()))
            .collect()
    });
    for (at, entry) in pending {
        let seen = without_overlay(|| super::stale_target::committed_target(&entry, catalog))?;
        with_slot((), |b| {
            if let Some(item) = b.borrow_mut().as_mut().and_then(|buf| buf.get_mut(at)) {
                item.seen = Some(seen);
            }
        });
    }
    Ok(())
}

/// Run `f` with this connection's open DDL buffer set aside, so a read sees
/// only committed rows. The buffer returns when `f` ends, also on a panic.
pub fn without_overlay<T>(f: impl FnOnce() -> T) -> T {
    struct Restore(Option<DdlBuffer>);
    impl Drop for Restore {
        fn drop(&mut self) {
            if let Some(buffer) = self.0.take() {
                with_slot((), |b| *b.borrow_mut() = Some(buffer));
            }
        }
    }
    let _restore = Restore(with_slot(None, |b| b.borrow_mut().take()));
    f()
}

/// Remove every deferred engine side effect from the active buffer, in
/// statement order, leaving its entries in place. COMMIT calls this once,
/// before it takes the entries.
pub fn drain_effects() -> Vec<DeferredDdlEffect> {
    with_slot(Vec::new(), |b| {
        b.borrow_mut()
            .as_mut()
            .map(|buf| {
                buf.iter_mut()
                    .flat_map(|item| std::mem::take(&mut item.effects))
                    .collect()
            })
            .unwrap_or_default()
    })
}

/// Run `f` over the entries this connection's open transaction has buffered,
/// in statement order. Returns `None` when no buffer is active — outside a
/// transaction, and outside any connection scope, there is nothing to overlay.
pub fn with_buffered<T>(f: impl FnOnce(&[BufferedDdl]) -> T) -> Option<T> {
    with_slot(None, |b| b.borrow().as_ref().map(|buf| f(buf)))
}

/// Source rows a clone's buffered copy-on-write entries hide.
#[derive(Debug, Default)]
pub struct CloneSuppressions {
    /// Source surrogates a buffered tombstone or copy-up hides.
    pub surrogates: std::collections::HashSet<u32>,
    /// Source KV keys a buffered KV tombstone hides.
    pub kv_keys: std::collections::HashSet<String>,
}

/// The source rows this connection's open transaction hides from the clone
/// `target_collection_key` (database-qualified) through the tombstones and
/// copy-ups it buffered. They land in the catalog at COMMIT, so a read or a
/// write inside the transaction applies them from here. Empty outside a
/// transaction.
pub fn buffered_clone_suppressions(target_collection_key: &str) -> CloneSuppressions {
    let names_target = |database_id: u64, collection: &str| {
        crate::control::planner::sql_plan_convert::convert::db_qualified(
            crate::types::DatabaseId::new(database_id),
            collection,
        ) == target_collection_key
    };
    with_buffered(|entries| {
        let mut hidden = CloneSuppressions::default();
        for item in entries {
            match &item.entry {
                CatalogEntry::PutCloneTombstone {
                    database_id,
                    collection,
                    source_surrogate,
                    ..
                }
                | CatalogEntry::PutCloneCopyup {
                    database_id,
                    collection,
                    source_surrogate,
                    ..
                } if names_target(*database_id, collection) => {
                    hidden.surrogates.insert(*source_surrogate);
                }
                CatalogEntry::PutKvCloneTombstone {
                    database_id,
                    collection,
                    kv_key,
                    ..
                } if names_target(*database_id, collection) => {
                    hidden.kv_keys.insert(kv_key.clone());
                }
                _ => {}
            }
        }
        hidden
    })
    .unwrap_or_default()
}

/// Take the accumulated buffer contents and deactivate.
pub fn take() -> Option<DdlBuffer> {
    let taken = with_slots(None, |b, pending, flushed| {
        pending.borrow_mut().clear();
        flushed.borrow_mut().clear();
        b.borrow_mut().take()
    });
    super::ephemeral_sequence::clear();
    taken
}

/// Deactivate and discard the buffer without returning its contents.
pub fn discard() {
    with_slots((), |b, pending, flushed| {
        pending.borrow_mut().clear();
        flushed.borrow_mut().clear();
        let _ = b.borrow_mut().take();
    });
    super::ephemeral_sequence::clear();
}

/// Record `stored` as awaiting lazy local Data Plane registration before the
/// next same-txn Data Plane op. Returns `false` if no buffer is active.
pub fn mark_needs_local_registration(stored: &StoredCollection) -> bool {
    with_slots(false, |b, pending, flushed| {
        if b.borrow().is_none() {
            return false;
        }
        let key = collection_key(stored.database_id, stored.tenant_id, &stored.name);
        flushed.borrow_mut().remove(&key);
        pending.borrow_mut().insert(key, stored.clone());
        true
    })
}

/// True when at least one buffered collection awaits local registration.
pub fn has_pending_local_registrations() -> bool {
    with_slots(false, |_b, pending, _flushed| !pending.borrow().is_empty())
}

/// True when `(database_id, tenant_id, name)` was created in this open
/// transaction and has not yet been flushed to local Data Plane cores.
pub fn is_unregistered_buffered_collection(
    database_id: nodedb_types::DatabaseId,
    tenant_id: u64,
    name: &str,
) -> bool {
    with_slots(false, |_b, pending, _flushed| {
        let pending = pending.borrow();
        !pending.is_empty() && pending.contains_key(&collection_key(database_id, tenant_id, name))
    })
}

/// Drain pending local registrations in deterministic `(db_id, tid, name)` order.
pub fn take_pending_local_registrations() -> Vec<StoredCollection> {
    with_slots(Vec::new(), |_b, pending, flushed| {
        let drained = std::mem::take(&mut *pending.borrow_mut());
        if drained.is_empty() {
            return Vec::new();
        }
        let mut flushed = flushed.borrow_mut();
        for key in drained.keys() {
            flushed.insert(key.clone());
        }
        let mut entries: Vec<(CollectionKey, StoredCollection)> = drained.into_iter().collect();
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        entries.into_iter().map(|(_, stored)| stored).collect()
    })
}

/// Lazily register any buffered uncommitted collections on local Data Plane
/// cores in a single deterministic `RegisterBatch` per `(database_id, tenant_id)`.
pub async fn flush_pending_local_registrations(
    state: &crate::control::state::SharedState,
) -> crate::Result<()> {
    let pending = take_pending_local_registrations();
    if pending.is_empty() {
        return Ok(());
    }
    let mut by_scope: BTreeMap<
        (u64, u64),
        Vec<nodedb_physical::physical_plan::DocumentRegisterSpec>,
    > = BTreeMap::new();
    for stored in &pending {
        let spec = crate::control::server::shared::ddl::neutral::collection::register::build_register_spec_from_stored(
            state, stored,
        )?;
        by_scope
            .entry((stored.database_id.as_u64(), stored.tenant_id))
            .or_default()
            .push(spec);
    }
    for ((db_id, tid), specs) in by_scope {
        if specs.is_empty() {
            continue;
        }
        let plan = nodedb_physical::physical_plan::PhysicalPlan::Document(
            nodedb_physical::physical_plan::DocumentOp::RegisterBatch(specs),
        );
        crate::control::server::broadcast::broadcast_register_to_all_cores(
            state,
            nodedb_types::TenantId::new(tid),
            nodedb_types::DatabaseId::new(db_id),
            plan,
            nodedb_types::TraceId::ZERO,
        )
        .await?;
    }
    Ok(())
}

/// Returns `true` if a DDL buffer is currently active on this connection.
pub fn is_active() -> bool {
    with_slot(false, |b| b.borrow().is_some())
}

/// Number of DDL statements buffered in this connection's active transaction.
pub fn buffer_len() -> usize {
    with_slot(0, |b| b.borrow().as_ref().map(|v| v.len()).unwrap_or(0))
}

/// Truncate the active buffer to `len` entries and unconditionally rebuild
/// pending local registrations from the surviving prefix, skipping keys that
/// have already been flushed in this transaction.
pub fn truncate(len: usize) {
    with_slots((), |b, pending, flushed| {
        let mut guard = b.borrow_mut();
        let Some(buf) = guard.as_mut() else {
            return;
        };
        buf.truncate(len);
        let flushed = flushed.borrow();
        let mut rebuilt = HashMap::new();
        for item in buf.iter() {
            match &item.entry {
                CatalogEntry::PutCollection(stored)
                | CatalogEntry::PutCollectionIfAbsent(stored) => {
                    let key = collection_key(stored.database_id, stored.tenant_id, &stored.name);
                    if !flushed.contains(&key) {
                        rebuilt.insert(key, (**stored).clone());
                    }
                }
                CatalogEntry::DeactivateCollection {
                    database_id,
                    tenant_id,
                    name,
                    ..
                }
                | CatalogEntry::PurgeCollection {
                    database_id,
                    tenant_id,
                    name,
                    ..
                } => {
                    rebuilt.remove(&(*database_id, *tenant_id, name.clone()));
                }
                _ => {}
            }
        }
        *pending.borrow_mut() = rebuilt;
    });
    super::ephemeral_sequence::clear();
}

#[cfg(test)]
#[path = "ddl_buffer_tests.rs"]
mod tests;
