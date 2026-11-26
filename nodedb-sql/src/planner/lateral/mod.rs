// SPDX-License-Identifier: Apache-2.0

//! LATERAL subquery planning.
//!
//! Handles `JOIN LATERAL (...) ON ...` items of a join chain, which a comma
//! LATERAL folds into, by classifying the correlation and emitting the
//! appropriate `SqlPlan::LateralTopK`, `SqlPlan::LateralLoop` or hash join
//! variant.

pub mod body;
pub mod correlation;
mod inner_order;
mod inner_projection;
mod inner_scan;
mod lateral_star;
pub mod on_subquery;
pub mod outer_clauses;
pub mod plan;
pub mod predicate_walk;
pub mod subquery;
