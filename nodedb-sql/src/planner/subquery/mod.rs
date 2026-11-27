// SPDX-License-Identifier: Apache-2.0

//! WHERE-clause subquery planning: `IN`, `EXISTS`, and scalar subqueries
//! rewritten into semi / anti / scalar joins, correlated or not.

pub mod correlate;
pub mod correlated_side;
pub mod empty_group;
pub mod exists;
pub mod extract;
pub mod in_correlated;
pub mod in_list;
pub mod scalar;
pub mod scalar_correlated;

pub use extract::{SubqueryExtraction, SubqueryJoin, extract_subqueries};
