// SPDX-License-Identifier: BUSL-1.1

//! The Control Plane's half of `CHECK` constraints, and enum labels.
//!
//! The Data Plane judges every `CHECK` against the stored post-image of every
//! write. A `CHECK` with a subquery needs the subquery's values there:
//! [`subquery`] splits the constraint by plane, [`index`] finds the ones a
//! collection has, [`written_rows`] names the writes they judge, and
//! [`facts`] reads the values in the write's transaction.
//!
//! [`statement`] and [`request`] check enum labels before planning.

mod facts;
mod index;
pub mod request;
pub mod statement;
mod subquery;
mod subquery_shape;
mod with_ast;
mod written_rows;

pub(crate) use facts::resolve_check_facts;
pub use index::SubqueryCheckIndex;
pub use request::{RequestChecks, enforce_request_checks};
pub use statement::enforce_statement_enum_labels;
pub(crate) use subquery::lower_subquery_check;
pub(crate) use written_rows::{
    refuse_unjudged_write, tasks_write_subquery_checked_row, writes_subquery_checked_row,
};
