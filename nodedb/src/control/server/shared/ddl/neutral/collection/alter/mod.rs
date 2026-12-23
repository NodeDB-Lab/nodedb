// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `ALTER COLLECTION` handlers, one file per sub-command,
//! plus the total dispatcher over `AlterCollectionOp`.

mod add_column;
mod add_column_columnar;
mod add_column_schemaless;
mod add_column_typed;
mod added_backfill;
mod alter_type;
mod column_dependents;
mod dispatch;
mod drop_column;
mod enforcement;
mod materialized_sum;
mod materialized_sum_commit;
mod materialized_sum_validate;
mod ownership;
mod rename_column;
mod strict_schema;
mod support;
mod vector_model;

pub use dispatch::dispatch_alter_collection;
