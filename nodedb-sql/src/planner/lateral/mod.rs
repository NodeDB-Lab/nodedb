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
pub(crate) mod lateral_star;
pub mod on_subquery;
mod outer_bare;
pub mod outer_clauses;
mod outer_ref;
pub(crate) mod plain;
pub mod plan;
pub mod predicate_walk;
pub mod subquery;
