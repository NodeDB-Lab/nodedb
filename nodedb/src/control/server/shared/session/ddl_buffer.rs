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

use super::audit_context::AuditCtx;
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
        });
        true
    })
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
mod tests {
    use super::super::conn_scope;
    use super::*;

    fn sample_entry(name: &str) -> CatalogEntry {
        CatalogEntry::DeleteSequence {
            database_id: 0,
            tenant_id: 1,
            name: name.to_string(),
            target_descriptor_version: 0,
            target_hlc: nodedb_types::Hlc::ZERO,
        }
    }

    /// A buffered tombstone and copy-up hide their source rows from the
    /// clone they name, and from no other collection.
    #[tokio::test]
    async fn buffered_clone_entries_hide_their_source_rows() {
        conn_scope::scoped(async {
            activate();
            assert!(try_buffer(CatalogEntry::PutCloneTombstone {
                database_id: 0,
                tenant_id: 1,
                collection: "docs".into(),
                source_surrogate: 7,
            }));
            assert!(try_buffer(CatalogEntry::PutCloneCopyup {
                database_id: 0,
                tenant_id: 1,
                collection: "docs".into(),
                source_surrogate: 8,
                target_surrogate: 80,
            }));
            assert!(try_buffer(CatalogEntry::PutKvCloneTombstone {
                database_id: 0,
                tenant_id: 1,
                collection: "cache".into(),
                kv_key: "k1".into(),
            }));
            let docs = buffered_clone_suppressions("docs");
            assert_eq!(
                docs.surrogates,
                [7, 8]
                    .into_iter()
                    .collect::<std::collections::HashSet<u32>>()
            );
            assert!(docs.kv_keys.is_empty());
            let cache = buffered_clone_suppressions("cache");
            assert!(cache.surrogates.is_empty());
            assert_eq!(
                cache.kv_keys,
                ["k1".to_string()]
                    .into_iter()
                    .collect::<std::collections::HashSet<String>>()
            );
        })
        .await;
        assert!(buffered_clone_suppressions("docs").surrogates.is_empty());
    }

    #[tokio::test]
    async fn inactive_buffer_does_not_capture() {
        conn_scope::scoped(async {
            assert!(!try_buffer(sample_entry("one")));
            assert!(!is_active());
        })
        .await;
    }

    #[tokio::test]
    async fn active_buffer_captures() {
        conn_scope::scoped(async {
            activate();
            assert!(is_active());
            assert!(try_buffer(sample_entry("one")));
            assert!(try_buffer(sample_entry("two")));
            assert_eq!(buffer_len(), 2);
            let buf = take().expect("buffer active");
            assert_eq!(buf.len(), 2);
            assert!(matches!(
                &buf[0].entry,
                CatalogEntry::DeleteSequence { name, .. } if name == "one"
            ));
            assert!(matches!(
                &buf[1].entry,
                CatalogEntry::DeleteSequence { name, .. } if name == "two"
            ));
            assert!(!is_active());
        })
        .await;
    }

    #[tokio::test]
    async fn a_deferred_effect_rides_the_last_entry_and_a_truncate_drops_it() {
        use super::super::ddl_effect::DeferredDdlEffect;
        let drop = |name: &str| DeferredDdlEffect::SortedIndexDrop {
            tenant_id: crate::types::TenantId::new(1),
            database_id: crate::types::DatabaseId::DEFAULT,
            collection: "scores".into(),
            index_name: name.into(),
        };
        conn_scope::scoped(async {
            activate();
            assert!(
                !defer_effect(drop("none")),
                "an empty buffer takes no effect"
            );
            try_buffer(sample_entry("one"));
            assert!(defer_effect(drop("kept")));
            try_buffer(sample_entry("two"));
            assert!(defer_effect(drop("dropped")));
            truncate(1);
            let effects = drain_effects();
            assert_eq!(effects.len(), 1);
            assert!(matches!(
                &effects[0],
                DeferredDdlEffect::SortedIndexDrop { index_name, .. } if index_name == "kept"
            ));
            assert!(drain_effects().is_empty(), "draining removes them");
            assert_eq!(buffer_len(), 1, "the entries stay");
        })
        .await;
    }

    #[tokio::test]
    async fn discard_clears_buffer() {
        conn_scope::scoped(async {
            activate();
            try_buffer(sample_entry("one"));
            discard();
            assert!(!is_active());
            assert!(take().is_none());
        })
        .await;
    }

    #[tokio::test]
    async fn take_on_inactive_returns_none() {
        conn_scope::scoped(async {
            assert!(take().is_none());
        })
        .await;
    }

    #[test]
    fn outside_any_scope_is_inert() {
        assert!(!is_active());
        assert!(!try_buffer(sample_entry("one")));
        assert!(take().is_none());
        assert_eq!(buffer_len(), 0);
        discard();
    }

    /// The buffer must survive a worker-thread hop mid-transaction: this is the
    /// exact failure a thread-local had, where post-`BEGIN` statements polled on
    /// another worker proposed DDL immediately instead of buffering it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn buffer_survives_worker_thread_migration() {
        conn_scope::scoped(async {
            activate();
            assert!(try_buffer(sample_entry("one")));
            for _ in 0..64 {
                tokio::task::yield_now().await;
            }
            assert!(is_active());
            assert!(try_buffer(sample_entry("two")));
            let buf = take().expect("buffer survives the hop");
            assert_eq!(buf.len(), 2);
        })
        .await;
    }
}
