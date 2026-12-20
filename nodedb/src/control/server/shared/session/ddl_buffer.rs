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

use crate::control::catalog_entry::CatalogEntry;

use super::audit_context::AuditCtx;
use super::ddl_effect::DeferredDdlEffect;

/// One buffered DDL statement: the unstamped `CatalogEntry`
/// plus the optional audit context captured from
/// [`super::audit_context::current()`] at buffer time. The audit
/// context is stamped at *statement* time, not at COMMIT time, so
/// each sub-entry's audit record correctly names the DDL that
/// produced it (not only the COMMIT).
#[derive(Debug, Clone)]
pub struct BufferedDdl {
    pub entry: CatalogEntry,
    pub audit: Option<AuditCtx>,
    /// Engine side effects the statement that buffered this entry owes at
    /// COMMIT, in statement order.
    pub effects: Vec<DeferredDdlEffect>,
    /// True when this buffered `PutCollection` has not yet been registered on
    /// local Data Plane cores (flushed lazily before the first same-txn Data
    /// Plane op, or coalesced into one `RegisterBatch` at COMMIT).
    pub needs_local_registration: bool,
}

/// Unstamped DDL entries buffered during a transaction.
pub type DdlBuffer = Vec<BufferedDdl>;

/// Run `f` against this connection's DDL buffer slot, or return `default`
/// when the caller runs outside any connection scope (Event Plane system
/// transactions, bootstrap, background DDL).
fn with_slot<T>(default: T, f: impl FnOnce(&RefCell<Option<DdlBuffer>>) -> T) -> T {
    super::conn_scope::with_scope(default, |scope| f(&scope.ddl_buffer))
}

/// Activate the DDL buffer for the current connection. Any subsequent call to
/// `try_buffer` will push into this buffer instead of returning `false`.
pub fn activate() {
    with_slot((), |b| {
        let mut guard = b.borrow_mut();
        if guard.is_none() {
            *guard = Some(Vec::new());
        }
    });
}

/// Try to buffer an unstamped DDL entry. Returns `true` if the buffer is
/// active and the entry was pushed. Returns `false` if no buffer is active
/// (caller must prepare and propose normally).
pub fn try_buffer(entry: CatalogEntry) -> bool {
    with_slot(false, |b| {
        let mut guard = b.borrow_mut();
        if let Some(buf) = guard.as_mut() {
            buf.push(BufferedDdl {
                entry,
                audit: super::audit_context::current(),
                effects: Vec::new(),
                needs_local_registration: false,
            });
            true
        } else {
            false
        }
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

/// Take the accumulated buffer contents and deactivate. Returns
/// `None` if the buffer was never activated.
pub fn take() -> Option<DdlBuffer> {
    let taken = with_slot(None, |b| b.borrow_mut().take());
    super::ephemeral_sequence::clear();
    taken
}

/// Deactivate and discard the buffer without returning its contents.
pub fn discard() {
    with_slot((), |b| {
        let _ = b.borrow_mut().take();
    });
    super::ephemeral_sequence::clear();
}

/// Mark the most recently buffered `PutCollection` entry as needing lazy
/// local Data Plane registration before the next same-txn Data Plane op.
/// Returns `true` if marked, `false` if no buffer is active or empty.
pub fn mark_needs_local_registration() -> bool {
    with_slot(false, |b| {
        let mut guard = b.borrow_mut();
        match guard.as_mut().and_then(|buf| buf.last_mut()) {
            Some(entry) => {
                entry.needs_local_registration = true;
                true
            }
            None => false,
        }
    })
}

/// Fast-path check for whether any buffered `PutCollection` awaits lazy
/// local Data Plane registration on this connection.
pub fn has_pending_local_registrations() -> bool {
    with_slot(false, |b| {
        b.borrow()
            .as_ref()
            .is_some_and(|buf| buf.iter().any(|item| item.needs_local_registration))
    })
}

/// Returns `true` when `(database_id, tenant_id, name)` was created in this
/// open transaction and has never been flushed to local Data Plane cores
/// (so zero rows can exist yet — e.g. `CREATE INDEX` can mark the index
/// `Ready` directly in the buffered `PutCollection` without a post-commit
/// backfill + `mark_ready` barrier).
pub fn is_unregistered_buffered_collection(
    database_id: nodedb_types::DatabaseId,
    tenant_id: u64,
    name: &str,
) -> bool {
    with_slot(false, |b| {
        let guard = b.borrow();
        let Some(buf) = guard.as_ref() else {
            return false;
        };
        let mut unregistered = false;
        for item in buf {
            match &item.entry {
                CatalogEntry::PutCollection(stored)
                | CatalogEntry::PutCollectionIfAbsent(stored)
                    if stored.database_id == database_id
                        && stored.tenant_id == tenant_id
                        && stored.name == name =>
                {
                    unregistered = item.needs_local_registration;
                }
                CatalogEntry::DeactivateCollection {
                    database_id: db,
                    tenant_id: tid,
                    name: n,
                    ..
                }
                | CatalogEntry::PurgeCollection {
                    database_id: db,
                    tenant_id: tid,
                    name: n,
                    ..
                } if *db == database_id.as_u64() && *tid == tenant_id && n == name => {
                    unregistered = false;
                }
                _ => {}
            }
        }
        unregistered
    })
}

/// Take all buffered `PutCollection` / `PutCollectionIfAbsent` collections
/// currently marked `needs_local_registration`, clearing the flag on each.
pub fn take_pending_local_registrations() -> Vec<crate::control::security::catalog::StoredCollection>
{
    with_slot(Vec::new(), |b| {
        let mut guard = b.borrow_mut();
        let Some(buf) = guard.as_mut() else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for item in buf.iter_mut() {
            if !item.needs_local_registration {
                continue;
            }
            item.needs_local_registration = false;
            match &item.entry {
                CatalogEntry::PutCollection(stored)
                | CatalogEntry::PutCollectionIfAbsent(stored) => out.push((**stored).clone()),
                _ => {}
            }
        }
        out
    })
}

/// Lazily register any buffered uncommitted collections on local Data Plane
/// cores in a single `RegisterBatch` barrier per `(database_id, tenant_id)`.
pub async fn flush_pending_local_registrations(
    state: &crate::control::state::SharedState,
) -> crate::Result<()> {
    let pending = take_pending_local_registrations();
    if pending.is_empty() {
        return Ok(());
    }
    let mut by_scope: std::collections::HashMap<
        (u64, u64),
        Vec<nodedb_physical::physical_plan::DocumentRegisterSpec>,
    > = std::collections::HashMap::new();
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

/// Number of DDL statements buffered in this connection's active
/// transaction. Returns 0 if no buffer is active.
pub fn buffer_len() -> usize {
    with_slot(0, |b| b.borrow().as_ref().map(|v| v.len()).unwrap_or(0))
}

/// Truncate the active buffer to `len` entries, discarding everything
/// buffered after that point. No-op if no buffer is active.
pub fn truncate(len: usize) {
    with_slot((), |b| {
        if let Some(buf) = b.borrow_mut().as_mut() {
            buf.truncate(len);
        }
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
