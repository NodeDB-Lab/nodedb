// SPDX-License-Identifier: BUSL-1.1

//! Apply user-defined CRS catalog entries to `SystemCatalog` redb.
//!
//! A define of a code that is live or dropped leaves the set unchanged. A
//! drop of a code that is not live, or that a catalog definition names,
//! leaves it unchanged too. Every node applies the same log over the same
//! catalog, so every node leaves the set alike, and the statement that
//! proposed the entry reads the set back to report the outcome.

use nodedb_crs::{CrsDef, Srid};

use crate::control::security::catalog::{SystemCatalog, catalog_err};

pub fn define(def: &CrsDef, catalog: &SystemCatalog) -> crate::Result<()> {
    catalog
        .define_custom_crs(def)
        .map(|_| ())
        .map_err(|e| catalog_err(&format!("define spatial_ref_sys {}", def.srid), e))
}

/// Retire `srid` unless a definition names it. The DDL checks the names
/// before it proposes. This check covers a definition that committed
/// between that check and the drop.
pub fn retire(srid: Srid, catalog: &SystemCatalog) -> crate::Result<()> {
    if !catalog.srid_referrers(srid)?.is_empty() {
        return Ok(());
    }
    catalog
        .drop_custom_crs(srid)
        .map(|_| ())
        .map_err(|e| catalog_err(&format!("drop spatial_ref_sys {srid}"), e))
}

#[cfg(test)]
#[path = "spatial_ref_sys_tests.rs"]
mod tests;
