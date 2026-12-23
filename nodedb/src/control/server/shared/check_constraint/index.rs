// SPDX-License-Identifier: BUSL-1.1

//! The subquery `CHECK`s of every collection, cached per schema version.
//!
//! Every staged write asks which subquery `CHECK`s its collection has. The
//! set is derived from the catalog once per schema version, which every DDL
//! raises. A collection without one costs one read lock and one hash probe.

use std::collections::HashMap;
use std::sync::{Arc, PoisonError, RwLock};

use nodedb_types::CollectionKey;

use super::subquery::{CheckSubquery, lower_subquery_check};
use crate::control::security::catalog::StoredCollection;
use crate::control::security::catalog::types::CheckConstraintDef;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

/// One stored subquery `CHECK`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SubqueryCheck {
    pub name: String,
    pub check_sql: String,
    /// The lowered subquery, or why no write can judge it.
    pub subquery: Result<CheckSubquery, String>,
}

/// `(database, tenant)`, then the collection's catalog name.
type ByCollection = HashMap<(u64, u64), HashMap<String, Arc<Vec<SubqueryCheck>>>>;

#[derive(Default)]
struct Snapshot {
    /// The schema version this set was derived from. `None` until the first
    /// read.
    schema_version: Option<u64>,
    checks: ByCollection,
}

/// The subquery `CHECK`s of this node's catalog.
#[derive(Default)]
pub struct SubqueryCheckIndex {
    snapshot: RwLock<Snapshot>,
}

impl SubqueryCheckIndex {
    fn checks(
        &self,
        state: &SharedState,
        database_id: DatabaseId,
        tenant_id: TenantId,
        name: &str,
    ) -> crate::Result<Option<Arc<Vec<SubqueryCheck>>>> {
        let schema_version = state.schema_version.current();
        let namespace = (database_id.as_u64(), tenant_id.as_u64());
        {
            let snapshot = self.snapshot.read().unwrap_or_else(PoisonError::into_inner);
            if snapshot.schema_version == Some(schema_version) {
                return Ok(lookup(&snapshot.checks, namespace, name));
            }
        }
        // The version is read before the catalog, so a DDL in between leaves
        // a set newer than its version, and the next read derives it again.
        let checks = derive(state)?;
        let found = lookup(&checks, namespace, name);
        let mut snapshot = self
            .snapshot
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        snapshot.schema_version = Some(schema_version);
        snapshot.checks = checks;
        Ok(found)
    }
}

fn lookup(
    checks: &ByCollection,
    namespace: (u64, u64),
    name: &str,
) -> Option<Arc<Vec<SubqueryCheck>>> {
    checks.get(&namespace)?.get(name).cloned()
}

fn derive(state: &SharedState) -> crate::Result<ByCollection> {
    let mut checks = ByCollection::new();
    let catalog = state.credentials.catalog();
    for stored in catalog.load_all_collections_across_databases()? {
        if let Some(found) = of_collection(&stored) {
            checks
                .entry((stored.database_id.as_u64(), stored.tenant_id))
                .or_default()
                .insert(stored.name.clone(), found);
        }
    }
    Ok(checks)
}

fn of_collection(stored: &StoredCollection) -> Option<Arc<Vec<SubqueryCheck>>> {
    let checks: Vec<SubqueryCheck> = stored
        .check_constraints
        .iter()
        .filter(|def| def.has_subquery)
        .map(of_def)
        .collect();
    (!checks.is_empty()).then(|| Arc::new(checks))
}

fn of_def(def: &CheckConstraintDef) -> SubqueryCheck {
    SubqueryCheck {
        name: def.name.clone(),
        check_sql: def.check_sql.clone(),
        subquery: lower_subquery_check(&def.check_sql)
            .and_then(|lowered| lowered.ok_or_else(|| "it holds no subquery".to_string())),
    }
}

/// The subquery `CHECK`s of `collection`, a database-qualified plan name.
/// `None` when it has none.
///
/// A collection this connection altered in its open transaction answers with
/// its uncommitted definition.
pub(crate) fn subquery_checks(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    collection: &str,
) -> crate::Result<Option<Arc<Vec<SubqueryCheck>>>> {
    let name = CollectionKey::from_qualified_str(database_id, collection)?.name();
    let uncommitted = crate::control::catalog_overlay::resolve_collection(
        database_id,
        tenant_id.as_u64(),
        name,
        None,
    );
    if let Some(stored) = uncommitted {
        return Ok(of_collection(&stored));
    }
    state
        .subquery_check_index
        .checks(state, database_id, tenant_id, name)
}

#[cfg(test)]
#[path = "index_tests.rs"]
mod tests;
