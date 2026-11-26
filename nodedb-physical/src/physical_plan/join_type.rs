// SPDX-License-Identifier: Apache-2.0

//! Physical join type names a `HashJoin` carries beyond the SQL join types.

/// The physical join type of a cross join that attaches a scalar
/// subquery's value to each outer row. The right side yields at most one
/// row. Zero rows attach NULL, and more than one row fails the query with
/// SQLSTATE `21000` (`cardinality_violation`).
pub const SCALAR_CROSS_JOIN: &str = "scalar_cross";
