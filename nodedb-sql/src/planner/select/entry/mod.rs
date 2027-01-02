// SPDX-License-Identifier: Apache-2.0

//! SELECT query routing and search lowering.

#[cfg(test)]
mod body_keys;
#[cfg(test)]
mod correlated_subquery_tests;
#[cfg(test)]
mod derived_join;
#[cfg(test)]
mod distinct_on;
#[cfg(test)]
mod fixtures;
#[cfg(test)]
mod having_alias;
#[cfg(test)]
mod having_group_key;
mod index_prefilter;
#[cfg(test)]
mod join_columns;
#[cfg(test)]
mod joined_subquery_keys;
#[cfg(test)]
mod lateral_clauses;
#[cfg(test)]
mod lateral_cte;
#[cfg(test)]
mod lateral_mixed_from;
#[cfg(test)]
mod lateral_on_subquery;
#[cfg(test)]
mod lateral_outer_names;
#[cfg(test)]
mod lateral_star;
#[cfg(test)]
mod lateral_temporal;
mod payload;
mod pk_prefilter;
mod query;
mod search;
#[cfg(test)]
mod search_over_relation;
#[cfg(test)]
mod select_list_scalar;

pub(crate) use query::plan_nested_arm;
pub use query::{plan_query, plan_statement_query};

#[cfg(test)]
mod relation_alias_capability;
