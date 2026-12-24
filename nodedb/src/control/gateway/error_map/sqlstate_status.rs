// SPDX-License-Identifier: BUSL-1.1

//! SQLSTATE to HTTP status, for an error that reaches HTTP as a SQLSTATE.
//!
//! A DDL error carries a SQLSTATE and a numeric code. Several DDL SQLSTATEs
//! share one code, so the status follows the SQLSTATE. `to_http` reads this
//! table for every gateway error, so it is the one status table.

use nodedb_types::error::sqlstate;

/// Map a SQLSTATE to an HTTP status.
///
/// - 5xx for an internal or system error, and for an unavailable server
/// - 4xx per class for a request the client must change
/// - 409 for a conflict or a constraint violation
/// - 429 for a rate limit
/// - 501 for an unsupported feature
pub(super) fn sqlstate_to_http_status(state: &str) -> u16 {
    const QUERY_CANCELED: &str = sqlstate::QUERY_CANCELED.0;
    match state {
        sqlstate::INSUFFICIENT_PRIVILEGE => 403,
        sqlstate::UNDEFINED_TABLE => 404,
        // The object already exists: the request conflicts with the catalog.
        "42710" | "42P07" | "42723" => 409,
        // A database or tenant is at its storage quota. Deleting data clears it.
        sqlstate::DISK_FULL => 507,
        sqlstate::TOO_MANY_CONNECTIONS => 429,
        // A configured quota the request exceeds. A retry fails the same way.
        sqlstate::CONFIGURATION_LIMIT_EXCEEDED => 400,
        // No leader or no quorum answered. A retry succeeds later.
        sqlstate::LOCK_NOT_AVAILABLE => 503,
        QUERY_CANCELED => 504,
        _ => class_status(state),
    }
}

/// The status of a SQLSTATE class.
fn class_status(state: &str) -> u16 {
    match state.get(..2).unwrap_or(state) {
        // No data, or an unknown database.
        "02" | "3D" => 404,
        "0A" => 501,
        // Connection failure, insufficient resources, operator intervention.
        "08" | "53" | "57" => 503,
        // Cardinality violation, data exception, invalid transaction state,
        // savepoint exception, syntax or access rule, program limit,
        // procedural exception.
        "21" | "22" | "25" | "3B" | "42" | "54" | "P0" => 400,
        // Constraint violation, dependent objects, transaction rollback,
        // object not in prerequisite state.
        "23" | "2B" | "40" | "55" => 409,
        "28" => 401,
        // `XX` internal error, `58` system error, and any other class.
        _ => 500,
    }
}

#[cfg(test)]
#[path = "sqlstate_status_tests.rs"]
mod tests;
