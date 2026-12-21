// SPDX-License-Identifier: BUSL-1.1

//! The arrays a plan reads.
//!
//! Arrays live in their own catalog, so no array is a touched collection.
//! A cached plan over an array still carries its schema (georef, attrs,
//! retention), so it must stop matching once the array changes.

use nodedb_array::types::ArrayId;
use nodedb_physical::physical_plan::{ArrayOp, ClusterArrayOp, PhysicalPlan};
use nodedb_types::{DatabaseId, TenantId};

use super::GatewayVersionSet;
use super::keys::array_version_key;
use crate::control::array_catalog::ArrayCatalogHandle;
use crate::control::planner::plan_children::children;

/// The catalog version of array `name` ([`ArrayCatalogEntry::catalog_version`]).
/// `0` when it does not exist.
///
/// [`ArrayCatalogEntry::catalog_version`]: crate::control::array_catalog::ArrayCatalogEntry::catalog_version
pub fn array_version(
    arrays: &ArrayCatalogHandle,
    database_id: u64,
    tenant_id: u64,
    name: &str,
) -> u64 {
    // A poisoned lock still holds a consistent mirror: every writer
    // replaces whole entries.
    let catalog = arrays
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    catalog
        .lookup_by_name_in_database(TenantId::new(tenant_id), DatabaseId::new(database_id), name)
        .map_or(0, |entry| entry.catalog_version())
}

/// `set` with one pseudo-entry per array `plan` reads.
pub fn with_arrays(
    mut set: GatewayVersionSet,
    plan: &PhysicalPlan,
    arrays: &ArrayCatalogHandle,
    database_id: u64,
    tenant_id: u64,
) -> GatewayVersionSet {
    for name in array_names(plan) {
        let version = array_version(arrays, database_id, tenant_id, &name);
        set = set.with_extra(array_version_key(database_id, tenant_id, &name), version);
    }
    set
}

/// Every array name `plan` reads, at any depth. Both operands of an
/// elementwise op count.
pub fn array_names(plan: &PhysicalPlan) -> Vec<String> {
    let mut out = Vec::new();
    collect(plan, &mut out);
    out
}

fn collect(plan: &PhysicalPlan, out: &mut Vec<String>) {
    match plan {
        PhysicalPlan::Array(op) => match op {
            ArrayOp::Elementwise { left, right, .. } => push_pair(left, right, out),
            other => out.push(other.primary_array().name.clone()),
        },
        PhysicalPlan::ClusterArray(op) => match op {
            ClusterArrayOp::Elementwise { left, right, .. } => push_pair(left, right, out),
            other => out.push(other.array_id().name.clone()),
        },
        _ => {}
    }
    for child in children(plan) {
        collect(child, out);
    }
}

fn push_pair(left: &ArrayId, right: &ArrayId, out: &mut Vec<String>) {
    out.push(left.name.clone());
    out.push(right.name.clone());
}

#[cfg(test)]
#[path = "array_keys_tests.rs"]
mod tests;
