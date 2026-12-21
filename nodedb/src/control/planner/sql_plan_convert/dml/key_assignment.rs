// SPDX-License-Identifier: BUSL-1.1

//! A plan-time assignment to a document's identity column keeps its key.
//!
//! A document row stays stored under its key when a write rewrites it in
//! place, so its identity column must keep naming that key. A changed column
//! makes SQL reads and key reads name different documents. Changing a key is
//! a DELETE plus an INSERT under the new key.

use nodedb_sql::types::{SqlExpr, SqlValue};

use super::super::value::sql_value_to_string;

/// Refuse an assignment that moves the document stored under `doc_id` off its
/// key.
///
/// An assignment to `identity_column` keeps the key when its right-hand side
/// is the column itself or `EXCLUDED.<column>` (both hold the row's key), or a
/// literal that renders as `doc_id`. A NULL literal is a NOT NULL violation.
pub(super) fn check_assignments_keep_key(
    collection: &str,
    identity_column: &str,
    assignments: &[(String, SqlExpr)],
    doc_id: &str,
) -> crate::Result<()> {
    for (field, expr) in assignments {
        if !field.eq_ignore_ascii_case(identity_column) {
            continue;
        }
        let keeps_key = match expr {
            SqlExpr::Column { name, .. } => name.eq_ignore_ascii_case(identity_column),
            SqlExpr::Literal(SqlValue::Null) => {
                return Err(crate::Error::RejectedConstraint {
                    collection: collection.to_string(),
                    constraint: "not_null".to_string(),
                    detail: format!("primary key '{identity_column}' cannot be set to NULL"),
                });
            }
            SqlExpr::Literal(value) => sql_value_to_string(value) == doc_id,
            _ => false,
        };
        if !keeps_key {
            return Err(crate::Error::RejectedConstraint {
                collection: collection.to_string(),
                constraint: "primary_key_immutable".to_string(),
                detail: format!(
                    "cannot change primary key '{identity_column}' of document '{doc_id}' \
                     in '{collection}': the row stays stored under its current key; DELETE \
                     the row and INSERT it under the new key"
                ),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "key_assignment_tests.rs"]
mod tests;
