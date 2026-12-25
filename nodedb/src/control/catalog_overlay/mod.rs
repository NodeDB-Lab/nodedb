// SPDX-License-Identifier: BUSL-1.1

//! Uncommitted-DDL overlay over the committed system catalog.
//!
//! DDL inside an explicit transaction is buffered per connection and lands in
//! the catalog only at COMMIT. Without an overlay every later statement in
//! that same transaction resolves names against the committed catalog and
//! misses its own `CREATE`. Each module here replays one connection's
//! buffered entries over a committed catalog read for one catalog kind, so a
//! transaction sees its own DDL in statement order while every other session
//! still sees only committed state. [`core`] holds the shared replay engine;
//! each other module supplies its kind's `targets` / `step` closures.
//!
//! Sequences use a different mechanism entirely — see
//! `control::sequence::ddl_overlay` — because `NEXTVAL` mutates shared
//! runtime state a rolled-back transaction must never let another connection
//! observe. Array DDL is not buffered at all: `CREATE`/`ALTER`/`DROP ARRAY`
//! refuse to run inside a transaction block (`array_catalog::ddl`), so
//! there is no uncommitted state for an overlay to replay.

mod collection;
mod core;
mod function;
mod index_record;
mod keyed_rows;
mod listing;
mod materialized_view;
mod owner;
mod presence;
mod procedure;
mod retention_policy;
mod sequence;
mod trigger;
mod vector_index_params;

pub use self::collection::{resolve_collection, resolve_tenant_collections};
pub use self::function::resolve_function;
pub use self::index_record::{resolve_index_record, resolve_index_records};
pub use self::keyed_rows::{
    resolve_auth_user, resolve_database, resolve_database_quota, resolve_oidc_provider,
    resolve_scope_grant, resolve_tenant_quota,
};
pub use self::listing::{RowChange, resolve_rows};
pub use self::materialized_view::resolve_materialized_view;
pub use self::owner::resolve_owner;
pub use self::presence::{exists_in_block, visible_in_block};
pub use self::procedure::resolve_procedure;
pub use self::retention_policy::{
    resolve_retention_policies, resolve_retention_policy, resolve_retention_policy_for_collection,
};
pub use self::sequence::resolve_tenant_sequences;
pub use self::trigger::resolve_trigger;
pub use self::vector_index_params::{
    resolve_collection_vector_index_params, resolve_vector_index_params,
};
