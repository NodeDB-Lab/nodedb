// SPDX-License-Identifier: BUSL-1.1

//! Implements `nodedb_sql::SqlCatalog` for Origin.
//!
//! The adapter acquires a descriptor lease at plan time. The
//! lease is what binds an in-flight query to the descriptor
//! version it was planned against: while the lease is held, no
//! DDL can bump the descriptor (drain blocks until the lease
//! releases or expires). This is the mechanism that closes the
//! planner-side race between "read descriptor" and "execute plan".
//!
//! Lease ownership is per-node, not per-query. Every call to
//! `get_collection` goes through `force-refresh the lease` via
//! the `lease::acquire_lease` fast path: if a valid lease
//! already exists, returns instantly with zero raft round-trips.
//! The first query on a cold collection pays one raft round-trip
//! to acquire; subsequent queries within the lease window read
//! from the in-memory cache. The renewal loop keeps held leases
//! alive indefinitely.
//!
//! **Drain interaction**: if the descriptor is being drained at
//! the version we read, `acquire_descriptor_lease` returns
//! `Err::RetryableSchemaChanged`. We surface that as
//! `SqlCatalogError::RetryableSchemaChanged`, which the statement
//! entry points catch and retry (until the statement deadline) together
//! with the post-planning lease acquisition, which can observe the
//! same drain. On any other lease-acquire failure we log and
//! proceed with the descriptor we read — lease acquisition is
//! best-effort; the planner's primary job is still to produce
//! a plan, and a transient lease glitch should not break user
//! queries.

mod adapter;
mod cagg_relation;
mod sequence_access;
mod sql_catalog_impl;
mod streaming_mv_relation;
mod text_index_fields;
mod type_convert;
mod vector_index_specs;

pub use adapter::OriginCatalog;
pub(crate) use text_index_fields::check_text_read;
pub(crate) use type_convert::{
    convert_collection_type, declared_column_info, document_declared_key,
};
