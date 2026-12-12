// SPDX-License-Identifier: Apache-2.0

mod aggregate_filter_planning;
mod ddl_constraint_rejection;
mod having_makes_aggregate;
mod index_lookup_sorted;
mod index_lookup_temporal;
mod limit_offset_bounds;
mod on_conflict_update_range_check;
mod point_get_operand_order;
mod positional_insert_column_binding;
mod qualified_column_predicates;
mod recursive_cte_outer_query;
mod schema_qualified_rejection;
mod timeseries_aggregate_routing;
mod timeseries_scan_tail;
mod truncate_engine_routing;
mod unbounded_defaults;
mod values_row_arity;
mod vector_issues_planning;
