// SPDX-License-Identifier: BUSL-1.1

//! KV engine CoW insert interception.
//!
//! Without a restricting write policy, an insert into a `Shadowed` clone
//! tombstones each written key before writing to the target so source rows are
//! suppressed. Under a write policy, stored rows (both target and source) are
//! authorized before any copy-up or tombstone is recorded, `keeps_stored_row`
//! honors existing rows (`Insert` / `InsertIfAbsent` / `Merge`), and unseen or
//! absent source-side keys fail closed with SQLSTATE `55006` so hidden and
//! absent keys never diverge.

use std::collections::{BTreeSet, HashSet};

use nodedb_types::{Lsn, RlsWriteCheck, TenantId};

use crate::control::clone::copyup::{KvCopyUpParams, perform_kv_clone_copyup};
use crate::control::clone::tombstone::{KvTombstoneParams, perform_kv_clone_tombstone};
use crate::control::crs_context::crs_context_for;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::ddl_buffer::buffered_clone_suppressions;
use crate::control::state::SharedState;
use crate::types::TxnId;
use nodedb_physical::physical_plan::{KvBatchIntent, KvOp, PhysicalPlan};
use nodedb_physical::physical_task::PhysicalTask;

use super::copy_source::{clone_source_view, copy_source_key};
use super::entry::CloneWriteOutcome;
use super::policy::{admit_kv_stored_body, target_write_predicate};
use super::probes::{ProbeTarget, fetch_kv_source_value, fetch_kv_target_value};
use super::util::{
    authorize_source_read, clone_engine_name, clone_write_requires_materialize,
    load_shadowed_clone, synthetic_affected_response, synthetic_empty_returning_response,
    write_err,
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum KvInsertMode {
    Put,
    Insert,
    InsertIfAbsent,
    Merge,
}

impl KvInsertMode {
    /// Whether an existing stored row prevents an overwrite (`Insert` raises
    /// `23505`; `InsertIfAbsent` skips the row). Applied ONLY under a write
    /// policy; without a policy, clone inserts keep main's unconditional
    /// tombstone path so `kv_insert_of_source_key_returns_one_row` stays green.
    fn keeps_stored_row(self) -> bool {
        matches!(self, Self::Insert | Self::InsertIfAbsent)
    }

    fn merges_stored_row(self) -> bool {
        matches!(self, Self::Merge)
    }

    fn overwrites_stored_row(self) -> bool {
        matches!(self, Self::Put | Self::Merge)
    }
}

struct ClassifiedKvInsert<'a> {
    collection_qualified: &'a str,
    mode: KvInsertMode,
    has_returning: bool,
    entries: Vec<(&'a [u8], &'a [u8])>,
}

fn classify(plan: &PhysicalPlan) -> Option<ClassifiedKvInsert<'_>> {
    match plan {
        PhysicalPlan::Kv(KvOp::Put {
            collection,
            key,
            value,
            returning,
            ..
        }) => Some(ClassifiedKvInsert {
            collection_qualified: collection.as_str(),
            mode: KvInsertMode::Put,
            has_returning: returning.is_some(),
            entries: vec![(key.as_slice(), value.as_slice())],
        }),
        PhysicalPlan::Kv(KvOp::Insert {
            collection,
            key,
            value,
            returning,
            ..
        }) => Some(ClassifiedKvInsert {
            collection_qualified: collection.as_str(),
            mode: KvInsertMode::Insert,
            has_returning: returning.is_some(),
            entries: vec![(key.as_slice(), value.as_slice())],
        }),
        PhysicalPlan::Kv(KvOp::InsertIfAbsent {
            collection,
            key,
            value,
            returning,
            ..
        }) => Some(ClassifiedKvInsert {
            collection_qualified: collection.as_str(),
            mode: KvInsertMode::InsertIfAbsent,
            has_returning: returning.is_some(),
            entries: vec![(key.as_slice(), value.as_slice())],
        }),
        PhysicalPlan::Kv(KvOp::InsertOnConflictUpdate {
            collection,
            key,
            value,
            returning,
            ..
        }) => Some(ClassifiedKvInsert {
            collection_qualified: collection.as_str(),
            mode: KvInsertMode::Merge,
            has_returning: returning.is_some(),
            entries: vec![(key.as_slice(), value.as_slice())],
        }),
        PhysicalPlan::Kv(KvOp::BatchPut {
            collection,
            entries,
            intent,
            returning,
            ..
        }) => {
            let mode = match intent {
                KvBatchIntent::Put | KvBatchIntent::Upsert => KvInsertMode::Put,
                KvBatchIntent::Insert => KvInsertMode::Insert,
                KvBatchIntent::InsertIfAbsent => KvInsertMode::InsertIfAbsent,
                KvBatchIntent::Merge { .. } => KvInsertMode::Merge,
            };
            Some(ClassifiedKvInsert {
                collection_qualified: collection.as_str(),
                mode,
                has_returning: returning.is_some(),
                entries: entries
                    .iter()
                    .map(|(k, v)| (k.as_slice(), v.as_slice()))
                    .collect(),
            })
        }
        _ => None,
    }
}

fn duplicate_key_error(collection: &str, key: &[u8]) -> crate::Error {
    let key_display = String::from_utf8_lossy(key);
    crate::Error::RejectedConstraint {
        collection: collection.to_string(),
        constraint: "unique".to_string(),
        detail: format!(
            "duplicate key value '{key_display}' violates primary-key uniqueness on '{collection}'"
        ),
    }
}

/// Remove entries skipped due to `InsertIfAbsent` on source-existing keys
/// while preserving `surrogates` alignment, `rls_write_check`, and all other
/// `BatchPut` fields.
fn prune_skipped_batch_entries(plan: &mut PhysicalPlan, skip_indices: &HashSet<usize>) {
    if skip_indices.is_empty() {
        return;
    }
    if let PhysicalPlan::Kv(KvOp::BatchPut {
        collection,
        declared_columns,
        entries,
        entry_ttls_ms,
        intent,
        surrogates,
        returning,
        rls_filters,
        rls_write_check,
    }) = plan
    {
        let kept_entries: Vec<(Vec<u8>, Vec<u8>)> = entries
            .iter()
            .enumerate()
            .filter(|(idx, _)| !skip_indices.contains(idx))
            .map(|(_, entry)| entry.clone())
            .collect();
        let kept_entry_ttls_ms: Vec<u64> = if entry_ttls_ms.is_empty() {
            Vec::new()
        } else {
            entry_ttls_ms
                .iter()
                .enumerate()
                .filter(|(idx, _)| !skip_indices.contains(idx))
                .map(|(_, ttl)| *ttl)
                .collect()
        };
        let kept_surrogates: Vec<_> = if surrogates.is_empty() {
            Vec::new()
        } else {
            surrogates
                .iter()
                .enumerate()
                .filter(|(idx, _)| !skip_indices.contains(idx))
                .map(|(_, s)| *s)
                .collect()
        };
        let preserved_write_check: RlsWriteCheck = rls_write_check.clone();
        *plan = PhysicalPlan::Kv(KvOp::BatchPut {
            collection: collection.clone(),
            declared_columns: declared_columns.clone(),
            entries: kept_entries,
            entry_ttls_ms: kept_entry_ttls_ms,
            intent: intent.clone(),
            surrogates: kept_surrogates,
            returning: returning.clone(),
            rls_filters: rls_filters.clone(),
            rls_write_check: preserved_write_check,
        });
    }
}

/// Hide or copy up source rows before a KV insert/upsert lands on a shadowed clone.
pub(super) async fn intercept_kv_clone_insert(
    state: &SharedState,
    task: &mut PhysicalTask,
    identity: &AuthenticatedIdentity,
    tenant_id: TenantId,
    txn_id: Option<TxnId>,
) -> crate::Result<CloneWriteOutcome> {
    let db_id = task.database_id;
    let (collection_qualified, mode, has_returning, owned_entries) = {
        let Some(classified) = classify(&task.plan) else {
            return Ok(CloneWriteOutcome::Passthrough);
        };
        let entries: Vec<(Vec<u8>, Vec<u8>)> = classified
            .entries
            .into_iter()
            .map(|(k, v)| (k.to_vec(), v.to_vec()))
            .collect();
        (
            classified.collection_qualified.to_string(),
            classified.mode,
            classified.has_returning,
            entries,
        )
    };

    let Some(clone) = load_shadowed_clone(
        state,
        tenant_id,
        db_id,
        &collection_qualified,
        "clone kv insert",
    )?
    else {
        return Ok(CloneWriteOutcome::Passthrough);
    };

    // Enforce source-collection read authorization BEFORE any probe or tombstone.
    authorize_source_read(state, identity, &clone.origin)?;

    let write_predicate = target_write_predicate(
        state,
        identity,
        tenant_id,
        db_id,
        &clone.qualified,
        &task.plan,
    )?;

    let Some(predicate) = write_predicate else {
        // Without a restricting write policy, preserve main's path so
        // `clone_write_suppresses_source_row::kv_insert_of_source_key_returns_one_row`
        // keeps overwriting source keys unconditionally.
        for (key, _) in &owned_entries {
            let kv_key = String::from_utf8_lossy(key).into_owned();
            perform_kv_clone_tombstone(KvTombstoneParams {
                tenant_id,
                state,
                target_db_id: db_id,
                target_collection: &clone.coll_name,
                kv_key,
            })
            .await
            .map_err(|e| write_err(format!("clone kv insert tombstone: {e}")))?;
        }
        return Ok(CloneWriteOutcome::Passthrough);
    };

    let crs = crs_context_for(state);
    // For fixed-body writes, validate every incoming row upfront before any
    // source probe so a disallowed payload never becomes a key-existence oracle.
    if mode != KvInsertMode::Merge {
        for (key, value) in &owned_entries {
            admit_kv_stored_body(&predicate, value, key, tenant_id, &clone.qualified, &crs)?;
        }
    }

    let catalog = state.credentials.catalog();
    let mut already_hidden = buffered_clone_suppressions(&clone.qualified).kv_keys;
    already_hidden.extend(
        catalog
            .list_kv_clone_tombstones(&clone.qualified)
            .map_err(|e| write_err(format!("clone kv insert: tombstone list: {e}")))?,
    );
    let view = clone_source_view(
        state,
        tenant_id,
        &clone.origin,
        clone.desc.bitemporal,
        &clone.source_coll_qualified,
    );
    let target = ProbeTarget {
        tenant_id,
        db_id,
        collection_qualified: &collection_qualified,
        txn_id,
    };

    // Plan every key FIRST; only mutate clone state after every precondition passes.
    let mut copyups: BTreeSet<Vec<u8>> = BTreeSet::new();
    let mut tombstones: BTreeSet<String> = BTreeSet::new();
    let mut skip_indices: HashSet<usize> = HashSet::new();

    for (idx, (key, _)) in owned_entries.iter().enumerate() {
        let key_str = String::from_utf8_lossy(key).into_owned();
        if let Some(target_val) = fetch_kv_target_value(state, identity, target, key)
            .await
            .map_err(|e| write_err(format!("clone kv insert probe: {e}")))?
        {
            if mode.overwrites_stored_row() {
                admit_kv_stored_body(
                    &predicate,
                    &target_val,
                    key,
                    tenant_id,
                    &clone.qualified,
                    &crs,
                )?;
            }
            if mode == KvInsertMode::Insert {
                return Err(duplicate_key_error(&clone.qualified, key));
            }
            continue;
        }

        let source_val = if already_hidden.contains(&key_str) {
            None
        } else {
            fetch_kv_source_value(state, identity, view, key)
                .await
                .map_err(|e| write_err(format!("clone kv insert source probe: {e}")))?
        };

        let Some(src_bytes) = source_val else {
            // Hidden by RLS, already tombstoned, or absent: refuse identically
            // with SQLSTATE 55006 so hidden and absent keys never diverge.
            return Err(clone_write_requires_materialize(
                state,
                db_id,
                &clone.coll_name,
                clone_engine_name(&clone.desc),
                "cannot decide write against an unseen or absent key under a write policy",
            )?);
        };

        if admit_kv_stored_body(
            &predicate,
            &src_bytes,
            key,
            tenant_id,
            &clone.qualified,
            &crs,
        )
        .is_err()
        {
            return Err(clone_write_requires_materialize(
                state,
                db_id,
                &clone.coll_name,
                clone_engine_name(&clone.desc),
                "cannot decide write against an unseen or absent key under a write policy",
            )?);
        }

        if mode.keeps_stored_row() {
            match mode {
                KvInsertMode::Insert => {
                    return Err(duplicate_key_error(&clone.qualified, key));
                }
                KvInsertMode::InsertIfAbsent => {
                    skip_indices.insert(idx);
                    continue;
                }
                KvInsertMode::Put | KvInsertMode::Merge => unreachable!(),
            }
        }

        if mode.merges_stored_row() {
            copyups.insert(key.clone());
        }
        tombstones.insert(key_str);
    }

    for key in copyups {
        let Some(source) = copy_source_key(state, identity, view, &key)
            .await
            .map_err(|e| write_err(format!("clone kv insert copyup fetch: {e}")))?
        else {
            return Err(clone_write_requires_materialize(
                state,
                db_id,
                &clone.coll_name,
                clone_engine_name(&clone.desc),
                "source row is no longer visible to copy up under a write policy",
            )?);
        };
        perform_kv_clone_copyup(KvCopyUpParams {
            state,
            tenant_id,
            target_db_id: db_id,
            target_collection: &clone.coll_name,
            source,
        })
        .await
        .map_err(|e| write_err(format!("clone kv insert copyup: {e}")))?;
    }

    for kv_key in tombstones {
        perform_kv_clone_tombstone(KvTombstoneParams {
            tenant_id,
            state,
            target_db_id: db_id,
            target_collection: &clone.coll_name,
            kv_key,
        })
        .await
        .map_err(|e| write_err(format!("clone kv insert tombstone: {e}")))?;
    }

    if !skip_indices.is_empty() {
        if skip_indices.len() == owned_entries.len() {
            let resp = if has_returning {
                synthetic_empty_returning_response(state.next_request_id())
            } else {
                synthetic_affected_response(state.next_request_id(), Lsn::ZERO, 0)
            };
            return Ok(CloneWriteOutcome::Handled(resp));
        }
        prune_skipped_batch_entries(&mut task.plan, &skip_indices);
    }

    Ok(CloneWriteOutcome::Passthrough)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_physical::physical_plan::KvDeclaredColumns;
    use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

    #[test]
    fn prune_skipped_batch_entries_keeps_entry_ttls_ms_in_lockstep() {
        let mut plan = PhysicalPlan::Kv(KvOp::BatchPut {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cache"),
            declared_columns: KvDeclaredColumns::none(),
            entries: vec![
                (b"k1".to_vec(), b"v1".to_vec()),
                (b"k2".to_vec(), b"v2".to_vec()),
                (b"k3".to_vec(), b"v3".to_vec()),
            ],
            entry_ttls_ms: vec![60_000, 0, 120_000],
            intent: KvBatchIntent::InsertIfAbsent,
            surrogates: vec![Surrogate::new(1), Surrogate::new(2), Surrogate::new(3)],
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
        });
        let skip = HashSet::from([0usize]);
        prune_skipped_batch_entries(&mut plan, &skip);
        match plan {
            PhysicalPlan::Kv(KvOp::BatchPut {
                entries,
                entry_ttls_ms,
                surrogates,
                ..
            }) => {
                assert_eq!(
                    entries,
                    vec![
                        (b"k2".to_vec(), b"v2".to_vec()),
                        (b"k3".to_vec(), b"v3".to_vec()),
                    ]
                );
                assert_eq!(entry_ttls_ms, vec![0, 120_000]);
                assert_eq!(surrogates, vec![Surrogate::new(2), Surrogate::new(3)]);
            }
            other => panic!("expected BatchPut, got {other:?}"),
        }
    }
}
