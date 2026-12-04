// SPDX-License-Identifier: Apache-2.0

//! Valid time on writes to bitemporal collections.

mod assign;
mod clause;
mod coerce;
mod columns;
mod error;
mod interval_clause;
mod lower;
mod refuse;
mod rows;
#[cfg(test)]
pub(crate) mod test_catalog;

pub use error::ValidTimeWriteError;
pub use interval_clause::clause_interval;
pub use lower::{assignments_with_valid_time, rows_with_valid_time};
pub use rows::row_interval;

pub(crate) use assign::extract_valid_assign;
pub(crate) use clause::{refuse_temporal_clause, refuse_temporal_clause_on};
pub(crate) use columns::{check_write_column, refuse_valid_column};
pub(crate) use interval_clause::{ClauseBound, ClauseValue, ValidTimeClause};
pub(crate) use refuse::{
    KV_WRITE, SPATIAL_WRITE, VECTOR_PRIMARY_WRITE, refuse_assign, refuse_row_intervals,
};
pub(crate) use rows::extract_valid_cell_rows;
