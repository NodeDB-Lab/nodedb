// SPDX-License-Identifier: BUSL-1.1

//! The replies of `CREATE VECTOR INDEX` to a name or a column that is
//! already indexed.

use crate::control::security::catalog::{IndexKind, StoredIndexRecord};

use super::super::super::result::{DdlError, DdlResult};
use super::options::IndexStatement;
use super::support::ddl_err;

const COMMAND: &str = "CREATE VECTOR INDEX";

/// The reply to a create over a column that already has a vector index.
pub(super) fn params_exist(
    stmt: &IndexStatement,
    collection: &str,
    field_name: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    if stmt.header.if_not_exists {
        return Ok(vec![status()]);
    }
    Err(ddl_err(
        "42710",
        format!(
            "a vector index already exists on '{collection}'{}; \
             use ALTER VECTOR INDEX to change its parameters",
            describe_column(field_name)
        ),
    ))
}

/// The reply to a create whose index name is live: success under
/// `IF NOT EXISTS` for a vector index, an error otherwise.
pub(super) fn name_taken(
    stmt: &IndexStatement,
    index_name: &str,
    taken: &StoredIndexRecord,
) -> Result<Vec<DdlResult>, DdlError> {
    if stmt.header.if_not_exists && taken.kind == IndexKind::Vector {
        return Ok(vec![status()]);
    }
    Err(ddl_err(
        "42710",
        format!(
            "index '{index_name}' already exists on '{}' ({})",
            taken.collection,
            taken.kind.display_type()
        ),
    ))
}

pub(super) fn status() -> DdlResult {
    DdlResult::Status {
        command: COMMAND.to_string(),
        rows_affected: None,
    }
}

pub(super) fn describe_column(field_name: &str) -> String {
    if field_name.is_empty() {
        String::new()
    } else {
        format!(" column '{field_name}'")
    }
}
