// SPDX-License-Identifier: Apache-2.0

//! CTE (WITH clause) and WITH RECURSIVE planning.

pub mod inline;
mod inline_dml;
mod inline_lateral;
mod inline_scan;
mod recursive_anchor;
mod recursive_arm;
mod recursive_clauses;
mod recursive_scan;
mod recursive_value;
mod validate;

pub use inline::inline_cte;
pub use inline_scan::reads_cte_body_unchanged;
pub(crate) use recursive_clauses::join_constraint;
pub use recursive_scan::{DEFAULT_MAX_RECURSION_DEPTH, plan_recursive_cte};
