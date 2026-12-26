// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral DDL family handlers + router.
//!
//! Handlers here build [`DdlResult`] / [`DdlError`] directly, carrying no
//! pgwire types. [`try_dispatch`] recognizes the migrated families and routes
//! to them; every other statement returns `None` so the transitional pgwire
//! delegation in the parent [`super::dispatch`] handles it.

pub mod alert;
#[cfg(test)]
mod alter_password_hash_tests;
pub mod apikey;
pub mod audit_intent;
pub mod auth_key;
mod auth_support;
pub mod auth_user;
pub mod blacklist;
pub(super) mod body_dml_validate;
pub mod bulk;
pub mod change_read_gate;
pub mod change_stream;
pub mod chunk_text;
pub mod cluster;
pub mod collection;
mod column_default;
#[cfg(test)]
mod commit_stale_tests;
pub mod conflict_policy;
pub mod constraint;
pub mod consumer_group;
pub mod continuous_agg;
pub mod convert;
pub mod crdt_ops;
#[cfg(test)]
mod create_commit_race_tests;
mod create_propose;
#[cfg(test)]
mod create_race_tests;
pub mod credential;
pub mod custom_type;
pub mod database;
mod declared_typmod;
pub mod deferred_effects;
pub mod dsl;
pub mod emergency_ddl;
pub mod emergency_recovery;
pub mod emergency_status;
pub mod estimate_count;
mod event_targets;
pub mod explain_ddl;
pub mod explain_tiers;
pub mod field_def;
pub mod function;
pub mod grant;
pub mod graph_ops;
pub mod impersonation;
mod index_create;
#[cfg(test)]
mod index_create_race_tests;
pub mod inspect;
pub mod inspect_audit;
pub mod kv_atomic;
pub mod kv_sorted_index;
pub mod last_value;
pub mod live_select;
pub mod maintenance;
pub mod match_ops;
pub mod materialized_view;
pub mod metering_ddl;
pub(crate) mod object_permission;
pub mod observability;
pub mod oidc;
pub mod org_ddl;
#[cfg(test)]
mod parent_race_tests;
pub mod period_lock;
pub mod permission_tree;
pub mod planning;
pub mod procedure;
pub mod push;
pub(crate) mod push_dlq;
pub mod push_parse;

pub mod query_functions;
pub mod quota_ddl;
pub mod rate_gate;
pub mod read_gate;
pub mod redaction;
mod refusal;
pub mod refuse_gate;
mod relation_taken;
pub mod replicate;
pub mod retention_policy;
pub(crate) mod rewrite_propose;
#[cfg(test)]
mod rewrite_race_tests;
pub mod rls;
pub mod role;
mod role_checks;
pub mod router;
pub mod schedule;
pub mod scope_ddl;
pub mod scope_query_ddl;
pub mod sequence;
pub mod service_account;
pub mod session_admin;
mod session_filter;
pub mod show_changes;
pub mod spatial;
pub mod spatial_ref_sys;
pub mod stream_select;
pub mod synonym_group;
pub mod system_ddl;
mod system_notice;
pub mod tenant;
mod tenant_visibility;
pub mod timeseries;
pub mod topic;
pub mod topic_subscribe;
pub mod transfer;
mod transfer_cross_shard;
pub mod tree_ops;
pub mod trigger;
pub mod typeguard;
pub mod user;
mod user_propose;
pub mod vector_replicate;
pub mod version_history;
pub mod weighted_pick;

pub use self::router::try_dispatch;
