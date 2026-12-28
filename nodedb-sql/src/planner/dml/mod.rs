// SPDX-License-Identifier: Apache-2.0

//! INSERT, UPSERT, UPDATE, DELETE, and TRUNCATE planning.

mod bulk_load;
mod insert;
mod subquery_select;
mod target;
mod truncate;
mod update_delete;
mod update_from;
mod upsert;

pub use bulk_load::plan_bulk_load;
pub use insert::plan_insert;
pub use truncate::plan_truncate_stmt;
pub use update_delete::{plan_delete, plan_update};
pub use upsert::plan_upsert;
