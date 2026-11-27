// SPDX-License-Identifier: Apache-2.0

//! Physical join type names a `HashJoin` carries beyond the SQL join types.

/// The physical join type of a cross join that attaches a scalar
/// subquery's value to each outer row. The right side yields at most one
/// row. Zero rows attach NULL, and more than one row fails the query with
/// SQLSTATE `21000` (`cardinality_violation`).
pub const SCALAR_CROSS_JOIN: &str = "scalar_cross";

/// The physical join type of a keyed left join that attaches a correlated
/// scalar subquery's value to each outer row. An outer row matching no
/// right row attaches NULL. An outer row matching two or more right rows
/// fails the query with SQLSTATE `21000` (`cardinality_violation`).
pub const SCALAR_LEFT_JOIN: &str = "scalar_left";

/// The physical join type of a correlated `NOT IN (subquery)`. The last
/// `on` pair is the value key, and every other pair is a correlation key.
/// The NULL rules of `NOT IN` apply within each outer row's group of right
/// rows.
pub const ANTI_NULL_AWARE_CORRELATED_JOIN: &str = "anti_null_aware_correlated";
