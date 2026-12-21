// SPDX-License-Identifier: BUSL-1.1

//! Decode the resolved apply pass of autocommit `MERGE` and `UPDATE ... FROM`
//! back into `PhysicalPlan::Document`.
//!
//! The write policy was decided on the proposing node over the resolved arms,
//! so every rebuilt plan stamps `decided_earlier_in_request()`.

use super::document::{ReturningFields, plan_targets};
use crate::bridge::envelope::PhysicalPlan;
use crate::control::wal_replication::types::ReplicatedSumTarget;
use crate::types::DatabaseId;
use nodedb_physical::physical_plan::document::MergeClauseOp;
use nodedb_physical::physical_plan::{DocumentOp, RowSource, UpdateValue};

/// The join the two writes share, as the record carries it.
pub(super) struct JoinFields<'a> {
    pub target_collection: &'a str,
    pub source: &'a RowSource,
    pub source_alias: &'a str,
    pub target_join_col: &'a str,
    pub source_join_col: &'a str,
    pub source_rows: &'a [Vec<u8>],
    pub resolved_sum_targets: &'a [ReplicatedSumTarget],
    pub declared_primary_key: Option<String>,
}

/// The three MERGE-only inputs, as the record carries them.
pub(super) struct MergeFields<'a> {
    pub clauses: &'a [MergeClauseOp],
    pub resolved_inserts: &'a [(String, u32)],
    pub resolved_insert_identities: &'a [(String, u32)],
}

pub(super) fn merge_apply(
    database_id: DatabaseId,
    join: JoinFields<'_>,
    merge: MergeFields<'_>,
    returning: ReturningFields<'_>,
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Document(DocumentOp::Merge {
        target_collection: nodedb_types::QualifiedCollection::from_stored(
            database_id,
            join.target_collection.to_owned(),
        )?,
        source: join.source.clone(),
        source_alias: join.source_alias.to_owned(),
        target_join_col: join.target_join_col.to_owned(),
        source_join_col: join.source_join_col.to_owned(),
        clauses: merge.clauses.to_vec(),
        returning: returning.returning,
        resolved_inserts: Some(merge.resolved_inserts.to_vec()),
        resolved_insert_identities: merge.resolved_insert_identities.to_vec(),
        source_rows: Some(join.source_rows.to_vec()),
        rls_filters: returning.rls_filters.to_vec(),
        rls_write_check: nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
        resolved_sum_targets: plan_targets(join.resolved_sum_targets),
        declared_primary_key: join.declared_primary_key,
        // A replicated apply is an autocommit write: it matches the current
        // target rows.
        target_system_time: nodedb_types::SystemTimeScope::Current,
    }))
}

pub(super) fn update_from_join_apply(
    database_id: DatabaseId,
    join: JoinFields<'_>,
    updates: &[(String, UpdateValue)],
    target_filters: &[u8],
    returning: ReturningFields<'_>,
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Document(DocumentOp::UpdateFromJoin {
        target_collection: nodedb_types::QualifiedCollection::from_stored(
            database_id,
            join.target_collection.to_owned(),
        )?,
        source: join.source.clone(),
        source_alias: join.source_alias.to_owned(),
        target_join_col: join.target_join_col.to_owned(),
        source_join_col: join.source_join_col.to_owned(),
        updates: updates.to_vec(),
        target_filters: target_filters.to_vec(),
        returning: returning.returning,
        source_rows: Some(join.source_rows.to_vec()),
        rls_filters: returning.rls_filters.to_vec(),
        rls_write_check: nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
        resolved_sum_targets: plan_targets(join.resolved_sum_targets),
        declared_primary_key: join.declared_primary_key,
        // A replicated apply is an autocommit write: it matches the current
        // target rows.
        target_system_time: nodedb_types::SystemTimeScope::Current,
    }))
}

#[cfg(test)]
#[path = "document_join_tests.rs"]
mod tests;
