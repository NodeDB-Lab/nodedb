// SPDX-License-Identifier: Apache-2.0

//! Subquery planning: `IN`, `EXISTS`, and scalar subqueries rewritten into
//! semi / anti / scalar joins, correlated or not. A scalar subquery plans
//! the same scalar join in WHERE and in the SELECT list.

pub mod correlate;
mod correlate_scope;
pub mod correlated_side;
pub mod empty_group;
pub mod exists;
pub mod extract;
pub mod in_correlated;
pub mod in_list;
pub mod quantified;
mod quantified_correlated;
pub mod quantified_scalar;
pub mod quantified_type_guard;
pub mod scalar;
pub mod scalar_correlated;
pub mod select_list;

pub use extract::{SubqueryExtraction, SubqueryJoin, extract_subqueries};
pub(crate) use select_list::{
    SelectListQuery, SelectListScalars, extract_select_list_scalars, holds_select_list_scalar,
    name_scalar_sort_keys, parse_scalar_order_item_key, scalar_order_item_key,
    unnamed_scalar_output_names,
};
