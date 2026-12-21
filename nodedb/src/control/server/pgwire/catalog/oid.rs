// SPDX-License-Identifier: BUSL-1.1

//! Stable, deterministic OID helpers for catalog relations.
//!
//! OIDs must be stable across server restarts, collection drop+recreate, and
//! across different nodes in a cluster. They are derived from a FNV-1a hash of
//! the collection or index identity so that the same logical object always
//! produces the same OID, regardless of creation order.
//!
//! The low 31 bits of the FNV-1a hash are used (so the value fits in a
//! positive i64), then 16384 is added to keep user OIDs above the reserved
//! range (0–16383) used by built-in Postgres system objects.

use crate::util::fnv1a_hash;

/// Well-known PostgreSQL OIDs for the catalog relations themselves, so
/// `'pg_class'::regclass` resolves the way clients expect.
pub const SYSTEM_REL_OIDS: &[(&str, i64)] = &[
    ("pg_class", 1259),
    ("pg_type", 1247),
    ("pg_attribute", 1249),
    ("pg_namespace", 2615),
    ("pg_index", 2610),
    ("pg_authid", 1260),
    ("pg_database", 1262),
    ("pg_proc", 1255),
    ("pg_constraint", 2606),
];

/// Stable OID for a collection, for use in `pg_class` and `pg_attribute`.
///
/// Key: `"{tenant_id}:{collection_name}"`
pub fn stable_collection_oid(tenant_id: u64, collection_name: &str) -> i64 {
    let key = format!("{tenant_id}:{collection_name}");
    16384 + (fnv1a_hash(key.as_bytes()) & 0x7FFF_FFFF) as i64
}

/// Stable OID for a secondary index, for use in `pg_index`.
///
/// Key: `"idx:{tenant_id}:{collection_name}:{index_name}"`
pub fn stable_index_oid(tenant_id: u64, collection_name: &str, index_name: &str) -> i64 {
    let key = format!("idx:{tenant_id}:{collection_name}:{index_name}");
    16384 + (fnv1a_hash(key.as_bytes()) & 0x7FFF_FFFF) as i64
}

/// Stable OID for a constraint, for use in `pg_constraint`.
///
/// Key: `"con:{tenant_id}:{collection_name}:{constraint_name}"`
pub fn stable_constraint_oid(tenant_id: u64, collection_name: &str, constraint_name: &str) -> i64 {
    let key = format!("con:{tenant_id}:{collection_name}:{constraint_name}");
    16384 + (fnv1a_hash(key.as_bytes()) & 0x7FFF_FFFF) as i64
}

/// Stable OID for a user-defined function or procedure, for use in `pg_proc`.
///
/// Key: `"proc:{tenant_id}:{database_id}:{proc_name}"`
pub fn stable_proc_oid(tenant_id: u64, database_id: u64, proc_name: &str) -> i64 {
    let key = format!("proc:{tenant_id}:{database_id}:{proc_name}");
    16384 + (fnv1a_hash(key.as_bytes()) & 0x7FFF_FFFF) as i64
}

#[cfg(test)]
#[path = "oid_tests.rs"]
mod tests;
