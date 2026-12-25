// SPDX-License-Identifier: BUSL-1.1

//! Validate a stamped entry against the locally persisted descriptor before it
//! is applied.
//!
//! The stamping half lives in [`super::descriptor_stamp`]; this module decides
//! whether an entry that arrives at the applier is the next version, a
//! historical replay to acknowledge, or a divergence to reject. Fenced deletes
//! and unversioned puts decide by incarnation clock in [`super::incarnation`].

use crate::control::catalog_entry::CatalogEntry;
use crate::control::security::catalog::SystemCatalog;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValidationOutcome {
    Apply,
    AlreadyApplied,
}

/// Validate every descriptor-bearing `Put*` entry against the locally
/// persisted version before applying it. Historical replay is idempotent for
/// all descriptor families, while equal-version conflicts and forward gaps
/// remain loud anomalies. A create (carried version 1) carrying a strictly
/// newer clock is the one exception: it is a recreate of the same name and
/// applies over the incarnation this node still holds.
///
/// A fenced delete, a soft delete, or an unversioned put that a later
/// incarnation has superseded is acknowledged without applying.
pub fn validate(
    entry: &CatalogEntry,
    catalog: &SystemCatalog,
) -> Result<ValidationOutcome, crate::Error> {
    match entry {
        CatalogEntry::PutCollection(stored) => {
            let current =
                catalog.get_collection(stored.database_id, stored.tenant_id, &stored.name)?;
            validate_one(
                &stored.name,
                stored.descriptor_version,
                stored.as_ref(),
                current.as_ref(),
                current.as_ref().map_or(0, |value| value.descriptor_version),
                stored.modification_hlc,
                current
                    .as_ref()
                    .map_or(nodedb_types::Hlc::ZERO, |value| value.modification_hlc),
            )
        }
        CatalogEntry::PutCollectionIfAbsent(stored) => {
            let current =
                catalog.get_collection(stored.database_id, stored.tenant_id, &stored.name)?;
            if current.is_some() {
                Ok(ValidationOutcome::AlreadyApplied)
            } else {
                validate_one(
                    &stored.name,
                    stored.descriptor_version,
                    stored.as_ref(),
                    None,
                    0,
                    stored.modification_hlc,
                    nodedb_types::Hlc::ZERO,
                )
            }
        }
        CatalogEntry::PutMaterializedView(stored) => {
            let current = catalog.get_materialized_view(
                stored.database_id,
                stored.tenant_id,
                &stored.name,
            )?;
            validate_one(
                &stored.name,
                stored.descriptor_version,
                stored.as_ref(),
                current.as_ref(),
                current.as_ref().map_or(0, |value| value.descriptor_version),
                stored.modification_hlc,
                current
                    .as_ref()
                    .map_or(nodedb_types::Hlc::ZERO, |value| value.modification_hlc),
            )
        }
        CatalogEntry::PutFunction(stored) => {
            let current = catalog.get_function_in_database(
                stored.database_id,
                stored.tenant_id,
                &stored.name,
            )?;
            // The row never holds the module its entry carries. The hash
            // identifies it.
            let mut incoming = stored.as_ref().clone();
            incoming.wasm_module = None;
            validate_one(
                &stored.name,
                stored.descriptor_version,
                &incoming,
                current.as_ref(),
                current.as_ref().map_or(0, |value| value.descriptor_version),
                stored.modification_hlc,
                current
                    .as_ref()
                    .map_or(nodedb_types::Hlc::ZERO, |value| value.modification_hlc),
            )
        }
        CatalogEntry::PutProcedure(stored) => {
            let current = catalog.get_procedure_in_database(
                stored.database_id,
                stored.tenant_id,
                &stored.name,
            )?;
            validate_one(
                &stored.name,
                stored.descriptor_version,
                stored.as_ref(),
                current.as_ref(),
                current.as_ref().map_or(0, |value| value.descriptor_version),
                stored.modification_hlc,
                current
                    .as_ref()
                    .map_or(nodedb_types::Hlc::ZERO, |value| value.modification_hlc),
            )
        }
        CatalogEntry::PutTrigger(stored) => {
            let current = catalog.get_trigger_in_database(
                stored.database_id,
                stored.tenant_id,
                &stored.name,
            )?;
            validate_one(
                &stored.name,
                stored.descriptor_version,
                stored.as_ref(),
                current.as_ref(),
                current.as_ref().map_or(0, |value| value.descriptor_version),
                stored.modification_hlc,
                current
                    .as_ref()
                    .map_or(nodedb_types::Hlc::ZERO, |value| value.modification_hlc),
            )
        }
        CatalogEntry::PutSequence(stored) => {
            let current =
                catalog.get_sequence(stored.database_id, stored.tenant_id, &stored.name)?;
            validate_one(
                &stored.name,
                stored.descriptor_version,
                stored.as_ref(),
                current.as_ref(),
                current.as_ref().map_or(0, |value| value.descriptor_version),
                stored.modification_hlc,
                current
                    .as_ref()
                    .map_or(nodedb_types::Hlc::ZERO, |value| value.modification_hlc),
            )
        }
        CatalogEntry::PutContinuousAggregate(stored) => {
            let current = catalog.get_continuous_aggregate(
                stored.database_id,
                stored.tenant_id,
                &stored.name,
            )?;
            validate_one(
                &stored.name,
                stored.descriptor_version,
                stored.as_ref(),
                current.as_ref(),
                current.as_ref().map_or(0, |value| value.descriptor_version),
                stored.modification_hlc,
                current
                    .as_ref()
                    .map_or(nodedb_types::Hlc::ZERO, |value| value.modification_hlc),
            )
        }
        CatalogEntry::PurgeCollection { .. }
        | CatalogEntry::DeleteSequence { .. }
        | CatalogEntry::DeleteTrigger { .. }
        | CatalogEntry::DeleteFunction { .. }
        | CatalogEntry::DeleteProcedure { .. }
        | CatalogEntry::DeleteMaterializedView { .. }
        | CatalogEntry::DeleteContinuousAggregate { .. }
        | CatalogEntry::DeleteSynonymGroup { .. }
        | CatalogEntry::DeleteTopicWithConsumerGroups { .. }
        | CatalogEntry::DeleteVectorIndexParams { .. }
        | CatalogEntry::DeleteChangeStream { .. }
        | CatalogEntry::DeleteConsumerGroup { .. }
        | CatalogEntry::DeleteArray { .. } => {
            super::incarnation::fence::check_delete(entry, catalog)
        }
        CatalogEntry::DeactivateCollection { .. }
        | CatalogEntry::PutSynonymGroup(_)
        | CatalogEntry::PutVectorIndexParams(_)
        | CatalogEntry::CreateTopicIfAbsent(_)
        | CatalogEntry::PutChangeStream(_)
        | CatalogEntry::PutConsumerGroupIfAbsent(_)
        | CatalogEntry::PutArray(_) => super::incarnation::fence::check_superseded(entry, catalog),
        CatalogEntry::CloneDatabase {
            target_descriptor,
            source_db_id,
            ..
        } => check_clone_once(target_descriptor.id, *source_db_id, catalog),
        CatalogEntry::RebootstrapMirror {
            database_id,
            entries,
        } => {
            let still_failed = catalog
                .get_database(nodedb_types::DatabaseId::new(*database_id))?
                .and_then(|d| d.mirror_origin)
                .is_some_and(|origin| {
                    matches!(origin.status, nodedb_types::MirrorStatus::Failed { .. })
                });
            if still_failed {
                for sub in entries {
                    validate(sub, catalog)?;
                }
            }
            Ok(ValidationOutcome::Apply)
        }
        _ => Ok(ValidationOutcome::Apply),
    }
}

/// Validate one row of a mirror's bootstrap image. The image holds the source's
/// row at its current version, and the versions below it never reach the mirror.
/// So a row with no prior is the base of that descriptor's history here, at any
/// version. Every other verdict is [`validate`]'s: a re-delivered image row is
/// acknowledged, and a divergent one stays a loud anomaly.
pub fn validate_image_row(
    entry: &CatalogEntry,
    catalog: &SystemCatalog,
) -> Result<ValidationOutcome, crate::Error> {
    match validate(entry, catalog) {
        Err(crate::Error::DescriptorVersionAnomaly { prior: 0, .. }) => {
            Ok(ValidationOutcome::Apply)
        }
        verdict => verdict,
    }
}

/// A clone applies once. Its lineage edge is the last write of `clone_apply`
/// and outlives a later drop of the child, so the edge marks a completed
/// clone. Re-applying re-reads the source's current collections into the
/// child.
fn check_clone_once(
    child: crate::types::DatabaseId,
    source_db_id: u64,
    catalog: &SystemCatalog,
) -> Result<ValidationOutcome, crate::Error> {
    let children = catalog.get_clone_children(crate::types::DatabaseId::new(source_db_id))?;
    Ok(if children.contains(&child) {
        ValidationOutcome::AlreadyApplied
    } else {
        ValidationOutcome::Apply
    })
}

fn validate_one<T: zerompk::ToMessagePack>(
    name: &str,
    carried: u64,
    incoming: &T,
    current: Option<&T>,
    prior: u64,
    incoming_hlc: nodedb_types::Hlc,
    current_hlc: nodedb_types::Hlc,
) -> Result<ValidationOutcome, crate::Error> {
    if carried == 0 {
        return Ok(ValidationOutcome::Apply);
    }
    // An older clock is a prior incarnation, whatever its version number.
    if current.is_some() && incoming_hlc < current_hlc {
        return Ok(ValidationOutcome::AlreadyApplied);
    }
    // A regressed version is a stale replay only if its clock is not ahead.
    // Records the HLC stamp has not set share the ZERO clock.
    if carried < prior && incoming_hlc <= current_hlc {
        return Ok(ValidationOutcome::AlreadyApplied);
    }
    // The stamp emits 1 only when no prior row existed — a later incarnation.
    if carried == 1 && incoming_hlc > current_hlc {
        return Ok(ValidationOutcome::Apply);
    }
    if carried == prior {
        let same_payload = current
            .map(|persisted| {
                let incoming = zerompk::to_msgpack_vec(incoming);
                let persisted = zerompk::to_msgpack_vec(persisted);
                matches!((incoming, persisted), (Ok(a), Ok(b)) if a == b)
            })
            .unwrap_or(false);
        return if same_payload {
            Ok(ValidationOutcome::AlreadyApplied)
        } else {
            Err(crate::Error::DescriptorVersionAnomaly {
                descriptor: name.to_string(),
                carried,
                prior,
            })
        };
    }
    if carried == prior.saturating_add(1) {
        return Ok(ValidationOutcome::Apply);
    }
    Err(crate::Error::DescriptorVersionAnomaly {
        descriptor: name.to_string(),
        carried,
        prior,
    })
}

#[cfg(test)]
#[path = "descriptor_validate_tests.rs"]
mod tests;
