// SPDX-License-Identifier: BUSL-1.1

//! Shape definition schema — re-exports from `nodedb-types`.
//!
//! All shape types are defined in `nodedb-types::sync::shape` so that both
//! Origin and NodeDB-Lite share identical definitions. This module
//! re-exports them for use within the Origin codebase.

pub use nodedb_types::id::ShapeId;
pub use nodedb_types::sync::shape::{ShapeDefinition, ShapeType};

use nodedb_types::DatabaseId;

/// Authenticated tenant and database boundary for shape subscriptions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShapeScope {
    pub tenant_id: u64,
    pub database_id: DatabaseId,
}

#[cfg(test)]
#[path = "definition_tests.rs"]
mod tests;
