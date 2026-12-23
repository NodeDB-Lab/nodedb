// SPDX-License-Identifier: BUSL-1.1

//! Derives the announced [`OutputSchema`] of a DML `RETURNING` clause.
//!
//! A `RETURNING` clause is a projection over the target collection, so it is
//! typed by the same rule a `SELECT` projection is: the resolved
//! [`Projection`] list is handed to
//! [`schema_from_projection`](super::columns::schema_from_projection), against
//! the same catalog column types and declared order. There is one derivation,
//! so a write and a read of the same column can never announce different types.
//!
//! A `CpComputed` entry is announced under its alias and recorded in
//! `cp_computed`, so the response shaper evaluates it per returned row.
//!
//! `RETURNING *` sets `is_star`, exactly as `SELECT *` does. The concrete
//! column list of a star is only knowable from the returned rows — a
//! schemaless row carries fields no catalog column declares — so the shaper
//! keeps the row-derived list and renders those cells as text, the same answer
//! `SELECT *` gives for the same row.

use nodedb_sql::SqlError;
use nodedb_sql::catalog::SqlCatalog;
use nodedb_sql::types::query::Projection;

use crate::control::planner::sql_plan_convert::output_schema_types::ColumnTypes;
use crate::control::server::response_shape::schema::OutputSchema;

use super::columns::{StarSide, column_types_for, declared_key_for, schema_from_star_sides};

/// The output schema a write announces for `returning` against `collection`.
///
/// `None` — the statement carries no `RETURNING` clause — announces nothing,
/// which is what a write with no result set must say. A catalog lookup error
/// is returned.
pub fn build_returning_schema<C: SqlCatalog + ?Sized>(
    returning: Option<&[Projection]>,
    collection: &str,
    catalog: &C,
    database_id: nodedb_types::DatabaseId,
) -> Result<OutputSchema, SqlError> {
    let Some(projection) = returning else {
        return Ok(OutputSchema::default());
    };
    let types = column_types_for(catalog, database_id, collection)?;
    let side = StarSide::for_collection(catalog, database_id, collection)?;
    Ok(OutputSchema {
        declared_key: declared_key_for(catalog, database_id, collection)?,
        ..schema_from_star_sides(
            projection,
            ColumnTypes::single(&types),
            std::slice::from_ref(&side),
            false,
        )
    })
}

#[cfg(test)]
#[path = "returning_tests.rs"]
mod tests;
