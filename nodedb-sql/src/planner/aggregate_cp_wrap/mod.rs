// SPDX-License-Identifier: Apache-2.0

//! Control-Plane projection over grouped results.

mod expression;
mod projection;
mod wrap;

pub(crate) use projection::{group_row_column, group_row_expr, items_need_group_row_tail};
pub(crate) use wrap::group_row_projection;
pub use wrap::wrap_aggregate_cp_items;
