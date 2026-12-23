// SPDX-License-Identifier: BUSL-1.1

//! The incarnation a fenced delete carries.

use super::row_key::Incarnation;
use crate::control::catalog_entry::CatalogEntry;

/// The incarnation a fenced delete targets. `None` for every other entry.
pub fn carried_target(entry: &CatalogEntry) -> Option<Incarnation> {
    match entry {
        CatalogEntry::PurgeCollection {
            target_descriptor_version,
            target_hlc,
            ..
        }
        | CatalogEntry::DeleteSequence {
            target_descriptor_version,
            target_hlc,
            ..
        }
        | CatalogEntry::DeleteTrigger {
            target_descriptor_version,
            target_hlc,
            ..
        }
        | CatalogEntry::DeleteFunction {
            target_descriptor_version,
            target_hlc,
            ..
        }
        | CatalogEntry::DeleteProcedure {
            target_descriptor_version,
            target_hlc,
            ..
        }
        | CatalogEntry::DeleteMaterializedView {
            target_descriptor_version,
            target_hlc,
            ..
        }
        | CatalogEntry::DeleteContinuousAggregate {
            target_descriptor_version,
            target_hlc,
            ..
        } => Some(Incarnation::versioned(
            *target_descriptor_version,
            *target_hlc,
        )),
        CatalogEntry::DeleteSynonymGroup { target_hlc, .. }
        | CatalogEntry::DeleteTopicWithConsumerGroups { target_hlc, .. }
        | CatalogEntry::DeleteVectorIndexParams { target_hlc, .. }
        | CatalogEntry::DeleteChangeStream { target_hlc, .. }
        | CatalogEntry::DeleteConsumerGroup { target_hlc, .. }
        | CatalogEntry::DeleteArray { target_hlc, .. } => {
            Some(Incarnation::unversioned(*target_hlc))
        }
        _ => None,
    }
}

/// Replace the incarnation a fenced delete targets. Other entries pass through.
pub fn with_target(mut entry: CatalogEntry, target: Incarnation) -> CatalogEntry {
    match &mut entry {
        CatalogEntry::PurgeCollection {
            target_descriptor_version,
            target_hlc,
            ..
        }
        | CatalogEntry::DeleteSequence {
            target_descriptor_version,
            target_hlc,
            ..
        }
        | CatalogEntry::DeleteTrigger {
            target_descriptor_version,
            target_hlc,
            ..
        }
        | CatalogEntry::DeleteFunction {
            target_descriptor_version,
            target_hlc,
            ..
        }
        | CatalogEntry::DeleteProcedure {
            target_descriptor_version,
            target_hlc,
            ..
        }
        | CatalogEntry::DeleteMaterializedView {
            target_descriptor_version,
            target_hlc,
            ..
        }
        | CatalogEntry::DeleteContinuousAggregate {
            target_descriptor_version,
            target_hlc,
            ..
        } => {
            *target_descriptor_version = target.descriptor_version;
            *target_hlc = target.hlc;
        }
        CatalogEntry::DeleteSynonymGroup { target_hlc, .. }
        | CatalogEntry::DeleteTopicWithConsumerGroups { target_hlc, .. }
        | CatalogEntry::DeleteVectorIndexParams { target_hlc, .. }
        | CatalogEntry::DeleteChangeStream { target_hlc, .. }
        | CatalogEntry::DeleteConsumerGroup { target_hlc, .. }
        | CatalogEntry::DeleteArray { target_hlc, .. } => {
            *target_hlc = target.hlc;
        }
        _ => {}
    }
    entry
}
