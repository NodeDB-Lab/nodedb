// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral materialized view DDL — CREATE / DROP / REFRESH / SHOW.

pub mod create;
mod create_streaming;
pub mod drop;
pub mod refresh;
mod select_exec;
pub mod show;
pub mod streaming_parse;

pub use create::create_materialized_view;
pub use drop::drop_materialized_view;
pub use refresh::refresh_materialized_view;
pub(crate) use select_exec::execute_select_in_txn_ordered;
pub(crate) use show::SHOW_MATERIALIZED_VIEWS_COLUMNS;
pub use show::show_materialized_views;
