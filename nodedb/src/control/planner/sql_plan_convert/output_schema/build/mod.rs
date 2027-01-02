// SPDX-License-Identifier: BUSL-1.1

//! Output schemas for read, aggregate, constant, and write plans.

mod aggregate;
mod constant;
#[cfg(test)]
mod fixtures;
mod schema;
mod set_operation;
mod tail_star;
mod whole_row;
mod window;

pub use schema::build_output_schema;
pub(super) use whole_row::whole_row_schema;
