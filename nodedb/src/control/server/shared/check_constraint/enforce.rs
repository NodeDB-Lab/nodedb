// SPDX-License-Identifier: BUSL-1.1

//! Entry point: dispatch each CHECK constraint to the simple or subquery
//! evaluator depending on whether it references a subquery.

use std::collections::HashMap;

use crate::control::security::catalog::types::CheckConstraintDef;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;

use super::subquery::enforce_subquery_check;

/// Evaluate subquery `CHECK` constraints for a document being written.
///
/// Non-subquery `CHECK` constraints are enforced on the Data Plane against
/// the resolved/merged post-image of every write.
pub async fn enforce_check_constraints(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: nodedb_types::DatabaseId,
    constraints: &[CheckConstraintDef],
    fields: &HashMap<String, nodedb_types::Value>,
) -> Result<(), DdlError> {
    for constraint in constraints {
        if constraint.has_subquery {
            enforce_subquery_check(state, identity, database_id, constraint, fields).await?;
        }
    }

    Ok(())
}

/// Build a [`DdlError`] with the given SQLSTATE + message.
pub(super) fn ddl_err(sqlstate: &str, msg: &str) -> DdlError {
    DdlError::new(sqlstate, msg)
}
