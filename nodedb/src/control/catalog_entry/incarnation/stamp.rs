// SPDX-License-Identifier: BUSL-1.1

//! Propose-time stamps for fenced deletes and for puts whose stored type has
//! no descriptor version.

use nodedb_types::{Hlc, HlcClock};

use super::target::{Incarnation, RowChange, delete_key, last_change, with_target, written_row};
use crate::control::catalog_entry::CatalogEntry;
use crate::control::security::catalog::SystemCatalog;

/// A clock strictly above `prior`, so a mutation always orders after the row
/// it replaces even when that row came from a peer whose clock ran ahead.
pub fn after(prior: Option<Hlc>, clock: &HlcClock, now: Hlc) -> Hlc {
    match prior {
        Some(prior) if prior >= now => clock.update(prior),
        _ => now,
    }
}

/// The incarnation a collection put leaves on its row. A put carrying one
/// (ALTER, UNDROP, MOVE TENANT) keeps it. Otherwise an active prior row keeps
/// its own, and a create names a new one with the put's clock.
pub fn collection_incarnation(
    carried: Hlc,
    prior: Option<&crate::control::security::catalog::StoredCollection>,
    stamped: Hlc,
) -> Hlc {
    if carried != Hlc::ZERO {
        return carried;
    }
    match prior {
        Some(prior) if prior.is_active && prior.incarnation != Hlc::ZERO => prior.incarnation,
        _ => stamped,
    }
}

/// Freeze a fenced delete's target from the committed row it names. An absent
/// row leaves the target `UNSTAMPED`. A failed read fails the stamp.
pub fn stamp_delete(entry: CatalogEntry, catalog: &SystemCatalog) -> crate::Result<CatalogEntry> {
    let target = match delete_key(&entry) {
        Some(key) => key.read(catalog)?,
        None => return Ok(entry),
    };
    Ok(with_target(entry, target.unwrap_or(Incarnation::UNSTAMPED)))
}

/// Stamp `modification_hlc` on a put whose stored type carries no descriptor
/// version. A create-only put that finds its row keeps the existing clock,
/// since apply keeps the existing definition.
pub fn stamp_put(
    mut entry: CatalogEntry,
    clock: &HlcClock,
    catalog: &SystemCatalog,
    now: Hlc,
) -> crate::Result<CatalogEntry> {
    let prior = match written_row(&entry) {
        Some((key, _)) => key.read(catalog)?.map(|row| row.hlc),
        None => return Ok(entry),
    };
    match &mut entry {
        CatalogEntry::CreateTopicIfAbsent(def) => def.modification_hlc = prior.unwrap_or(now),
        CatalogEntry::PutSynonymGroup(row) => row.modification_hlc = after(prior, clock, now),
        CatalogEntry::PutVectorIndexParams(row) => {
            row.modification_hlc = after(prior, clock, now);
        }
        CatalogEntry::PutChangeStream(row) => row.modification_hlc = after(prior, clock, now),
        CatalogEntry::PutConsumerGroupIfAbsent(def) => def.modification_hlc = prior.unwrap_or(now),
        CatalogEntry::PutArray(row) => {
            row.modification_hlc = after(prior, clock, now);
            // A create names its incarnation. ALTER and MOVE TENANT carry the
            // incarnation of the row they replace.
            if row.incarnation == Hlc::ZERO {
                row.incarnation = row.modification_hlc;
            }
        }
        _ => {}
    }
    Ok(entry)
}

/// Name the incarnation a clone's shadow collections take: the propose clock,
/// fresh for every clone. A re-stamp keeps the named one.
pub fn stamp_clone(mut entry: CatalogEntry, now: Hlc) -> CatalogEntry {
    if let CatalogEntry::CloneDatabase { incarnation, .. } = &mut entry
        && *incarnation == Hlc::ZERO
    {
        *incarnation = now;
    }
    entry
}

/// True when the last entry of `prior` that touches the row `entry` writes is a
/// delete. Committed state still holds that row, but apply finds none.
pub fn deleted_in_batch(prior: &[CatalogEntry], entry: &CatalogEntry) -> bool {
    written_row(entry).is_some_and(|(key, _)| last_change(prior, &key) == Some(RowChange::Deleted))
}

/// Stamp a put whose row an earlier entry of the same batch deletes. The put
/// writes a new object, so it takes the first version and an incarnation of its
/// own, and a create-only put takes its own definition. Its clock orders after
/// the deleted row, so a replay of the delete never removes the new object.
pub fn stamp_recreate(
    mut entry: CatalogEntry,
    clock: &HlcClock,
    catalog: &SystemCatalog,
) -> crate::Result<CatalogEntry> {
    let deleted = match written_row(&entry) {
        Some((key, _)) => key.read(catalog)?.map(|row| row.hlc),
        None => return Ok(entry),
    };
    let hlc = after(deleted, clock, clock.now());
    match &mut entry {
        CatalogEntry::PutCollection(row) | CatalogEntry::PutCollectionIfAbsent(row) => {
            row.descriptor_version = 1;
            row.modification_hlc = hlc;
            row.incarnation = hlc;
            let constraints = crate::control::security::catalog::collection_constraints(row);
            row.constraint_version = u64::from(!constraints.is_empty());
        }
        CatalogEntry::PutMaterializedView(row) => {
            (row.descriptor_version, row.modification_hlc) = (1, hlc);
        }
        CatalogEntry::PutFunction(row) => {
            (row.descriptor_version, row.modification_hlc) = (1, hlc);
        }
        CatalogEntry::PutProcedure(row) => {
            (row.descriptor_version, row.modification_hlc) = (1, hlc);
        }
        CatalogEntry::PutTrigger(row) => {
            (row.descriptor_version, row.modification_hlc) = (1, hlc);
        }
        CatalogEntry::PutSequence(row) => {
            (row.descriptor_version, row.modification_hlc) = (1, hlc);
        }
        CatalogEntry::PutContinuousAggregate(row) => {
            (row.descriptor_version, row.modification_hlc) = (1, hlc);
        }
        CatalogEntry::PutSynonymGroup(row) => row.modification_hlc = hlc,
        CatalogEntry::PutVectorIndexParams(row) => row.modification_hlc = hlc,
        CatalogEntry::CreateTopicIfAbsent(row) => row.modification_hlc = hlc,
        CatalogEntry::PutChangeStream(row) => row.modification_hlc = hlc,
        CatalogEntry::PutConsumerGroupIfAbsent(row) => row.modification_hlc = hlc,
        CatalogEntry::PutArray(row) => {
            row.modification_hlc = hlc;
            row.incarnation = hlc;
        }
        _ => {}
    }
    Ok(entry)
}

/// Retarget a fenced delete at the row an earlier entry of the same batch
/// leaves behind. Committed state does not yet hold that row.
pub fn retarget_in_batch(prior: &[CatalogEntry], entry: CatalogEntry) -> CatalogEntry {
    let Some(key) = delete_key(&entry) else {
        return entry;
    };
    match last_change(prior, &key) {
        Some(RowChange::Written(target)) => with_target(entry, target),
        // The row is absent, so a second delete in the batch applies unfenced.
        Some(RowChange::Deleted) => with_target(entry, Incarnation::UNSTAMPED),
        None => entry,
    }
}

#[cfg(test)]
#[path = "stamp_tests.rs"]
mod tests;
