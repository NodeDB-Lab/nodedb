// SPDX-License-Identifier: BUSL-1.1

//! The one guard `DROP COLUMN` and `RENAME COLUMN` run before they change a
//! schema.
//!
//! A stored rule names a column by text or by expression. No statement rewrites
//! that name, so the change is refused with SQLSTATE `2BP01` while any rule
//! holds it.

use nodedb_types::DatabaseId;

use crate::control::security::catalog::StoredCollection;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;

use super::super::support::err;

/// SQLSTATE `dependent_objects_still_exist`.
const DEPENDENT_OBJECTS_STILL_EXIST: &str = "2BP01";

/// What the statement does to the column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in super::super) enum ColumnOperation {
    Drop,
    Rename,
}

impl ColumnOperation {
    fn verb(self) -> &'static str {
        match self {
            Self::Drop => "drop",
            Self::Rename => "rename",
        }
    }
}

/// The column a statement is about to drop or rename.
pub(in super::super) struct ColumnChange<'a> {
    pub database_id: DatabaseId,
    pub tenant_id: u64,
    /// The collection as the catalog holds it before the change.
    pub coll: &'a StoredCollection,
    /// The strict schema of `coll`.
    pub schema: &'a nodedb_types::columnar::StrictSchema,
    pub column: &'a str,
    pub operation: ColumnOperation,
}

/// One stored rule that names the column.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Dependent {
    /// The kind and name of the rule.
    pub what: String,
    /// The statement or step that releases the column.
    pub release: String,
}

impl Dependent {
    pub(super) fn new(what: impl Into<String>, release: impl Into<String>) -> Self {
        Self {
            what: what.into(),
            release: release.into(),
        }
    }
}

/// Refuse the change with SQLSTATE `2BP01` while a stored rule names the
/// column. The error names the column, the rule and the next step.
pub(in super::super) fn refuse_if_column_has_dependents(
    state: &SharedState,
    change: &ColumnChange<'_>,
) -> Result<(), DdlError> {
    let mut found = super::collection_rules::dependent(state, change)?;
    if found.is_none() {
        found = super::access_rules::dependent(state, change)?;
    }
    if found.is_none() {
        found = super::related_objects::dependent(state, change)?;
    }
    let Some(dependent) = found else {
        return Ok(());
    };
    Err(err(
        DEPENDENT_OBJECTS_STILL_EXIST,
        format!(
            "cannot {} column '{}' of '{}': {} names it; {}",
            change.operation.verb(),
            change.column,
            change.coll.name,
            dependent.what,
            dependent.release
        ),
    ))
}
