// SPDX-License-Identifier: BUSL-1.1

//! Decode the document secondary-index variants back to their plans.
//!
//! `DocIndexBuild` becomes `DocumentOp::BackfillIndex` and `DocIndexRetire`
//! becomes `DocumentOp::DropIndex`. Each carries every field of its plan, so
//! a replica runs the build or purge the proposer planned.

use crate::bridge::envelope::PhysicalPlan;
use crate::types::DatabaseId;
use nodedb_physical::physical_plan::{DocIndexFence, DocIndexOwner, DocumentOp};
use nodedb_types::QualifiedCollection;

/// The fields of a `DocIndexBuild` record.
pub(super) struct IndexBuildFields<'a> {
    pub collection: &'a str,
    pub path: &'a str,
    pub is_array: bool,
    pub unique: bool,
    pub case_insensitive: bool,
    pub predicate: Option<&'a str>,
    pub owner: &'a DocIndexOwner,
    pub fence: DocIndexFence,
}

/// Rebuild a `BackfillIndex` plan. The replica scans the rows it holds at
/// the entry's log position.
pub(super) fn index_build(
    database_id: DatabaseId,
    fields: IndexBuildFields<'_>,
) -> crate::Result<PhysicalPlan> {
    let IndexBuildFields {
        collection,
        path,
        is_array,
        unique,
        case_insensitive,
        predicate,
        owner,
        fence,
    } = fields;
    Ok(PhysicalPlan::Document(DocumentOp::BackfillIndex {
        collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
        path: path.to_owned(),
        is_array,
        unique,
        case_insensitive,
        predicate: predicate.map(str::to_owned),
        owner: owner.clone(),
        fence,
    }))
}

/// Rebuild a `DropIndex` plan. The replica removes `owner` from `field`.
pub(super) fn index_retire(
    database_id: DatabaseId,
    collection: &str,
    field: &str,
    owner: &DocIndexOwner,
    fence: DocIndexFence,
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Document(DocumentOp::DropIndex {
        collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
        field: field.to_owned(),
        owner: owner.clone(),
        fence,
    }))
}

#[cfg(test)]
#[path = "document_index_tests.rs"]
mod tests;
