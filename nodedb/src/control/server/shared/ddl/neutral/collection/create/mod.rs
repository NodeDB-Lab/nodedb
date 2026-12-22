// SPDX-License-Identifier: BUSL-1.1

//! `CREATE COLLECTION` / `CREATE TABLE` DDL — split by concern.
//!
//! Modules:
//! - [`build`] — the shared `build_and_persist` body + `Variant`
//! - [`build_columns`] — generated-field and composite-key checks for `build`
//! - [`build_flags`] — name / flag validation for `build`
//! - [`build_primary_engine`] — vector-primary resolution for `build`
//! - [`build_post_create`] — post-create side effects for `build`
//! - [`engine_option`] — `WITH (engine='...')` parsing/validation
//! - `purge_dropped` — the purge of a soft-deleted collection a CREATE replaces
//! - [`handler`] — the `create_collection` entry point
//! - [`table`] — the `create_table` entry point
//! - [`request`] — `CreateCollectionRequest`
//!
//! `build_columns`, `build_flags` and `build_primary_engine` are internal to
//! [`build`].
//! `build_post_create` also serves `ALTER ... ADD COLUMN`, which creates a
//! `SERIAL` column's sequence the way CREATE does. Each is scoped no wider
//! than its callers.

pub mod build;
pub(in crate::control::server::shared::ddl::neutral::collection::create) mod build_columns;
pub(in crate::control::server::shared::ddl::neutral::collection::create) mod build_flags;
pub(in crate::control::server::shared::ddl::neutral::collection) mod build_post_create;
pub(in crate::control::server::shared::ddl::neutral::collection::create) mod build_primary_engine;
pub mod engine_option;
pub mod handler;
mod purge_dropped;
pub mod request;
pub mod table;

pub use handler::create_collection;
pub use request::CreateCollectionRequest;
pub use table::create_table;
