// SPDX-License-Identifier: BUSL-1.1

//! Reversal of transactional DDL that `finalize_pending` already applied, after
//! the buffered DML that depended on it failed to dispatch.
//!
//! The reversal is DDL like any other: it takes the preparation lease, is
//! stamped from committed state, and applies only under the token that owns
//! the lease. No other DDL interleaves between the stamp and the apply. A
//! descriptor another DDL changed after the finalize is refused, never
//! overwritten.

use std::sync::atomic::Ordering;

use nodedb_cluster::{MetadataEntry, PendingDdlObject};

use crate::control::catalog_entry::incarnation::RowKey;
use crate::control::catalog_entry::incarnation::target::{carried_target, delete_key, written_row};
use crate::control::catalog_entry::{self, CatalogEntry};
use crate::control::data_log_targets::DataLogTargets;
use crate::control::metadata_proposer::MetadataRaftHandle;
use crate::control::security::catalog::SystemCatalog;
use crate::control::state::SharedState;

use super::ddl_flush::propose_and_await;
use super::ddl_reversal::{
    UnversionedKey, holds_what_it_left, is_terminal_delete, reverse_create, unversioned_key,
};

/// Undo every object `finalize_pending` already applied to the catalog, as one
/// fenced batch. A fresh create is deleted, an alter is restored from the
/// `before_image` captured at propose time. Every failure is returned: the
/// caller surfaces it alongside the original dispatch failure.
///
/// The authorization barrier runs after the preparation lease is released,
/// as on the single-statement path.
pub(super) async fn compensate_finalized(
    state: &SharedState,
    objects: &[PendingDdlObject],
) -> crate::Result<()> {
    let handle = state.metadata_raft_handle()?;
    let _local_guard = crate::control::metadata_proposer::lock_ddl_preparation_async(state).await;
    let lease =
        crate::control::metadata_proposer::acquire_ddl_prepare_lease_async(state, handle.as_ref())
            .await?;
    let reversed = propose_reversals(state, handle.as_ref(), lease.token(), objects).await;
    lease.release().await;
    let Some((log_index, data_log_targets)) = reversed? else {
        return Ok(());
    };
    // A restored constraint set is live on the collection's data log before
    // the compensation returns. The restored descriptor's document index
    // steps run too. The reversal is committed, so a failed constraint
    // install or index step never fails it.
    data_log_targets.install(state).await;
    // The compensation restores prior authorization state, which binds every
    // node like any other authorization change.
    if super::ddl_authorization::objects_bear_authorization(objects)? {
        super::ddl_authorization::barrier_at(state, log_index).await?;
    }
    Ok(())
}

/// Plan, stamp, and propose the reversal batch under the preparation lease
/// `token`, then check that every reversal applied. Returns `None` when every
/// entry created and deleted its own descriptor with no net catalog change.
async fn propose_reversals(
    state: &SharedState,
    handle: &dyn MetadataRaftHandle,
    token: u64,
    objects: &[PendingDdlObject],
) -> crate::Result<Option<(u64, DataLogTargets)>> {
    let catalog = state.credentials.catalog();
    let reversals = plan_reversals(objects, catalog)?;
    if reversals.is_empty() {
        return Ok(None);
    }
    let stamped =
        catalog_entry::descriptor_stamp::stamp_batch(reversals, &state.hlc_clock, catalog)?;
    let targets = DataLogTargets::of(catalog, &stamped)?;
    let mut entries = Vec::with_capacity(stamped.len());
    for entry in &stamped {
        entries.push(MetadataEntry::CatalogDdl {
            payload: catalog_entry::encode(entry)?,
        });
    }
    let prepared = MetadataEntry::DdlPrepared {
        token,
        entry: Box::new(MetadataEntry::Batch { entries }),
    };
    let log_index = propose_and_await(state, handle, &prepared).await?;
    if state.metadata_ddl.applied_token.load(Ordering::Acquire) != token {
        return Err(crate::Error::MetadataDdlSuperseded { log_index });
    }
    for entry in &stamped {
        verify_applied(entry, catalog)?;
    }
    Ok(Some((log_index, targets)))
}

/// One finalized object, decoded, with the image it replaced.
struct Applied<'a> {
    entry: CatalogEntry,
    /// `None` when the transaction created the descriptor.
    before_image: Option<&'a [u8]>,
}

/// Identity used to collapse multiple mutations to the same descriptor within
/// one transaction batch.
#[derive(PartialEq, Eq)]
enum CompensationKey<'a> {
    Versioned(RowKey<'a>),
    Unversioned(UnversionedKey),
}

fn compensation_key(entry: &CatalogEntry) -> Option<CompensationKey<'_>> {
    if let Some((key, _)) = written_row(entry) {
        return Some(CompensationKey::Versioned(key));
    }
    if let Some(key) = delete_key(entry) {
        return Some(CompensationKey::Versioned(key));
    }
    unversioned_key(entry).map(CompensationKey::Unversioned)
}

/// One reversal per descriptor, in first-mention order, with every restored
/// row-level policy last: installing one types its predicate against the
/// columns of its collection, so the collection is restored before it.
///
/// Within one transaction every object of a descriptor is a create, or every
/// one is an alter, because each was classified against the same committed
/// state. A created descriptor is deleted at the incarnation the transaction
/// left; if this transaction also deleted it, finalize already removed it and
/// no reversal is emitted. An altered or dropped committed descriptor is
/// restored from that shared `before_image`.
fn plan_reversals(
    objects: &[PendingDdlObject],
    catalog: &SystemCatalog,
) -> crate::Result<Vec<CatalogEntry>> {
    let mut applied = Vec::with_capacity(objects.len());
    for object in objects {
        applied.push(match object {
            PendingDdlObject::Create { entry } => Applied {
                entry: catalog_entry::decode(wire_payload(entry)?)?,
                before_image: None,
            },
            PendingDdlObject::Alter {
                entry,
                before_image,
            } => Applied {
                entry: catalog_entry::decode(wire_payload(entry)?)?,
                before_image: Some(before_image.as_slice()),
            },
        });
    }

    // `(compensation key, first index, last index)` per descriptor.
    let mut groups: Vec<(Option<CompensationKey<'_>>, usize, usize)> = Vec::new();
    for (index, object) in applied.iter().enumerate() {
        let key = compensation_key(&object.entry);
        let existing = key.as_ref().and_then(|key| {
            groups
                .iter_mut()
                .find(|(grouped, _, _)| grouped.as_ref() == Some(key))
        });
        match existing {
            Some(group) => group.2 = index,
            None => groups.push((key, index, index)),
        }
    }

    let mut reversals = Vec::with_capacity(groups.len());
    for (key, first, last) in groups {
        if let Some(CompensationKey::Versioned(ref row_key)) = key {
            refuse_if_changed(row_key, &applied[last].entry, catalog)?;
        }
        match applied[first].before_image {
            Some(before_image) => reversals.push(catalog_entry::decode(before_image)?),
            None if is_terminal_delete(&applied[last].entry) => {}
            None => reversals.push(reverse_create(&applied[last].entry)?),
        }
    }
    // Stable, so every other reversal keeps its order.
    reversals.sort_by_key(|entry| matches!(entry, CatalogEntry::PutRlsPolicy(_)));
    Ok(reversals)
}

/// Refuse the reversal when the row is no longer the one this transaction
/// left: a later DDL owns it, and a reversal will overwrite it. A row with a
/// clock is compared by incarnation, a row without one by its whole definition.
fn refuse_if_changed(
    key: &RowKey<'_>,
    last: &CatalogEntry,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    let unchanged = if key.carries_clock() {
        key.read(catalog)? == written_row(last).map(|(_, incarnation)| incarnation)
    } else {
        holds_what_it_left(last, catalog)?
    };
    if unchanged {
        return Ok(());
    }
    Err(crate::Error::Internal {
        detail: format!(
            "commit compensation: '{}' changed after this transaction's DDL was finalized; \
             the reversal is refused",
            key.name()
        ),
    })
}

/// Fail when the applier acknowledged a reversal instead of applying it.
fn verify_applied(entry: &CatalogEntry, catalog: &SystemCatalog) -> crate::Result<()> {
    let (key, applied) = if let Some(key) = delete_key(entry) {
        let applied = match carried_target(entry) {
            // A purge keeps its inactive row, at the target's clock, until the
            // storage reclaim finishes.
            Some(target) => key.read(catalog)?.is_none_or(|row| row.hlc == target.hlc),
            None => holds_what_it_left(entry, catalog)?,
        };
        (key, applied)
    } else if let Some((key, written)) = written_row(entry) {
        let applied = if key.carries_clock() {
            key.read(catalog)? == Some(written)
        } else {
            holds_what_it_left(entry, catalog)?
        };
        (key, applied)
    } else {
        return Ok(());
    };
    if applied {
        return Ok(());
    }
    Err(crate::Error::Internal {
        detail: format!(
            "commit compensation: the reversal of '{}' was acknowledged as superseded \
             instead of applied",
            key.name()
        ),
    })
}

/// The opaque catalog payload `entry` carries, regardless of audit wrapping.
fn wire_payload(entry: &MetadataEntry) -> crate::Result<&[u8]> {
    match entry {
        MetadataEntry::CatalogDdl { payload }
        | MetadataEntry::CatalogDdlAudited { payload, .. } => Ok(payload),
        other => Err(crate::Error::Internal {
            detail: format!(
                "commit compensation: pending DDL wire shape is not CatalogDdl: {other:?}"
            ),
        }),
    }
}

#[cfg(test)]
#[path = "ddl_compensate_tests.rs"]
mod tests;
