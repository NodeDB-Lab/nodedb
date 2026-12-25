// SPDX-License-Identifier: BUSL-1.1

//! Cascade orchestrator — composes the per-kind enumerators into a
//! single `collect_dependents` call.
//!
//! The caller (DROP COLLECTION handler) uses the result in two ways:
//!
//! 1. **Default (no CASCADE)**: non-empty result → reject with
//!    `NodeDbError::dependent_objects_exist` listing every dependent
//!    by kind and name.
//! 2. **With CASCADE**: emit `Delete*` catalog entries for every
//!    dependent in the same metadata-raft commit as the
//!    `PurgeCollection`, so there is no window where a dependent
//!    points at a missing collection.
//!
//! Cycle detection: `visited: HashSet<(kind, name)>` is threaded
//! through every enumerator call. The MV walker has its own internal
//! bound (`materialized_views::MAX_DEPTH`); exceeding it bubbles up
//! as `NodeDbError::CascadeCycle` and the orchestrator forwards it.

use std::collections::HashSet;

use crate::control::security::catalog::SystemCatalog;
use crate::types::DatabaseId;

use super::{
    change_streams, continuous_aggregates, materialized_views, rls, schedules, sequences,
    timeseries_rules, triggers,
};

/// Kind of dependent object returned by the orchestrator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum DependentKind {
    Sequence,
    Trigger,
    RlsPolicy,
    MaterializedView,
    StreamingMaterializedView,
    ContinuousAggregate,
    ChangeStream,
    Schedule,
    Alert,
    RetentionPolicy,
}

impl DependentKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Sequence => "sequence",
            Self::Trigger => "trigger",
            Self::RlsPolicy => "rls_policy",
            Self::MaterializedView => "materialized_view",
            Self::StreamingMaterializedView => "streaming_materialized_view",
            Self::ContinuousAggregate => "continuous_aggregate",
            Self::ChangeStream => "change_stream",
            Self::Schedule => "schedule",
            Self::Alert => "alert",
            Self::RetentionPolicy => "retention_policy",
        }
    }
}

/// One cascade-dependent object.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Dependent {
    pub kind: DependentKind,
    pub name: String,
}

/// Enumerate every catalog object that transitively depends on
/// `(tenant_id, root_collection)`. Sorted deterministically by
/// `(kind, name)` so error messages and cascade commits are stable.
///
/// `visited` is an out-parameter the caller owns so repeated calls
/// (e.g. a transactional DROP of several collections) don't re-walk
/// the same subgraphs.
pub fn collect_dependents(
    catalog: &SystemCatalog,
    database_id: DatabaseId,
    tenant_id: u64,
    root_collection: &str,
    visited: &mut HashSet<(DependentKind, String)>,
) -> crate::Result<Vec<Dependent>> {
    let mut out: Vec<Dependent> = Vec::new();

    for name in sequences::find_implicit_sequences(
        catalog,
        database_id.as_u64(),
        tenant_id,
        root_collection,
    )? {
        if visited.insert((DependentKind::Sequence, name.clone())) {
            out.push(Dependent {
                kind: DependentKind::Sequence,
                name,
            });
        }
    }
    for name in triggers::find_triggers_on(catalog, database_id, tenant_id, root_collection)? {
        if visited.insert((DependentKind::Trigger, name.clone())) {
            out.push(Dependent {
                kind: DependentKind::Trigger,
                name,
            });
        }
    }
    for name in rls::find_rls_policies_on(catalog, database_id, tenant_id, root_collection)? {
        if visited.insert((DependentKind::RlsPolicy, name.clone())) {
            out.push(Dependent {
                kind: DependentKind::RlsPolicy,
                name,
            });
        }
    }
    for name in
        materialized_views::find_mvs_sourcing(catalog, database_id, tenant_id, root_collection)?
    {
        if visited.insert((DependentKind::MaterializedView, name.clone())) {
            out.push(Dependent {
                kind: DependentKind::MaterializedView,
                name,
            });
        }
    }
    for name in materialized_views::find_streaming_mvs_sourcing(
        catalog,
        database_id,
        tenant_id,
        root_collection,
    )? {
        if visited.insert((DependentKind::StreamingMaterializedView, name.clone())) {
            out.push(Dependent {
                kind: DependentKind::StreamingMaterializedView,
                name,
            });
        }
    }
    for name in continuous_aggregates::find_continuous_aggregates_on(
        catalog,
        database_id,
        tenant_id,
        root_collection,
    )? {
        if visited.insert((DependentKind::ContinuousAggregate, name.clone())) {
            out.push(Dependent {
                kind: DependentKind::ContinuousAggregate,
                name,
            });
        }
    }
    for name in
        change_streams::find_change_streams_on(catalog, database_id, tenant_id, root_collection)?
    {
        if visited.insert((DependentKind::ChangeStream, name.clone())) {
            out.push(Dependent {
                kind: DependentKind::ChangeStream,
                name,
            });
        }
    }
    for name in
        schedules::find_schedules_referencing(catalog, database_id, tenant_id, root_collection)?
    {
        if visited.insert((DependentKind::Schedule, name.clone())) {
            out.push(Dependent {
                kind: DependentKind::Schedule,
                name,
            });
        }
    }

    for name in timeseries_rules::find_alerts_on(catalog, database_id, tenant_id, root_collection)?
    {
        if visited.insert((DependentKind::Alert, name.clone())) {
            out.push(Dependent {
                kind: DependentKind::Alert,
                name,
            });
        }
    }
    for name in timeseries_rules::find_retention_policies_on(
        catalog,
        database_id,
        tenant_id,
        root_collection,
    )? {
        if visited.insert((DependentKind::RetentionPolicy, name.clone())) {
            out.push(Dependent {
                kind: DependentKind::RetentionPolicy,
                name,
            });
        }
    }

    out.sort();
    Ok(out)
}

/// Convenience builder for the
/// [`crate::Error::DependentObjectsExist`] variant so call sites
/// don't repeat the kind-string conversion.
pub fn dependents_error(tenant_id: u64, root_name: &str, deps: &[Dependent]) -> crate::Error {
    let pairs: Vec<(String, String)> = deps
        .iter()
        .map(|d| (d.kind.as_str().to_string(), d.name.clone()))
        .collect();
    crate::Error::DependentObjectsExist {
        tenant_id,
        root_kind: "collection",
        root_name: root_name.to_string(),
        dependent_count: deps.len(),
        dependents: pairs,
    }
}

#[cfg(test)]
#[path = "orchestrator_tests.rs"]
mod tests;
