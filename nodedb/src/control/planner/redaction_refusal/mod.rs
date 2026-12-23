// SPDX-License-Identifier: BUSL-1.1

mod aggregate;
mod expr_reads;
mod graph;
mod lookup;
mod materialized;
mod orchestrated;
mod plan;
mod streaming_mv;
mod text;

pub(crate) use aggregate::collect_columns;
pub use expr_reads::renamed_columns;
pub use expr_reads::{
    RedactionReadCheck, refuse_redacted_expression_reads, refuse_redacted_expression_reads_in_tasks,
};
pub use materialized::{
    refuse_redacted_aggregate_columns, refuse_redacted_materialized_sum,
    refuse_redacted_view_sources,
};
pub use plan::{
    refuse_unredactable_graph_collection, refuse_unredactable_graph_match,
    refuse_unredactable_graph_match_scoped, refuse_unredactable_plan, refuse_unredactable_tasks,
};
pub use streaming_mv::{refuse_redacted_streaming_mv, refuse_redacted_streaming_mv_filters};
