// SPDX-License-Identifier: Apache-2.0

//! LATERAL subquery planning.
//!
//! Handles `FROM t, LATERAL (SELECT ...) x` and `JOIN LATERAL (...) ON true`
//! patterns by classifying the correlation and emitting the appropriate
//! `SqlPlan::LateralTopK`, `SqlPlan::LateralLoop` or hash join variant.

pub mod correlation;
mod inner_order;
mod inner_projection;
mod lateral_star;
pub mod outer_clauses;
pub mod plan;
pub mod subquery;
