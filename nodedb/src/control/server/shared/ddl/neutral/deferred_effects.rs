// SPDX-License-Identifier: BUSL-1.1

//! Run the engine side effects a transaction's index DDL deferred to COMMIT.
//!
//! COMMIT calls [`run_deferred_effects`] once the buffered catalog entries
//! landed, in statement order. Each effect runs through the same function its
//! statement runs in autocommit, so a transactional index ends in the same
//! engine state as an autocommit one.

use crate::control::server::shared::session::ddl_effect::DeferredDdlEffect;
use crate::control::state::SharedState;

use super::super::result::DdlError;
use super::collection::index::build::build_secondary_index;
use super::collection::index::kv_index::drop_kv_index;
use super::collection::index::teardown;
use super::collection::index::text_build::build_text_index;
use super::collection::index::text_drop::finish_text_index_drop;
use super::kv_sorted_index::SortedIndexTarget;
use super::kv_sorted_index::dispatch::register_in_engine;
use super::kv_sorted_index::drop_in_engine;

/// Run every effect in order. A failed effect does not stop the ones after
/// it: the catalog committed them all, and each owes its own engine state.
/// Returns the first error and logs the later ones.
pub(crate) async fn run_deferred_effects(
    state: &SharedState,
    effects: Vec<DeferredDdlEffect>,
) -> crate::Result<()> {
    let mut first_error = None;
    for effect in effects {
        let collection = effect_collection(&effect).to_string();
        let Err(error) = run_one(state, effect).await else {
            continue;
        };
        let error = effect_error(&collection, error);
        if first_error.is_none() {
            first_error = Some(error);
        } else {
            tracing::error!(
                %collection,
                %error,
                "a later index DDL engine step of this COMMIT failed too"
            );
        }
    }
    first_error.map_or(Ok(()), Err)
}

/// The collection an effect changes.
fn effect_collection(effect: &DeferredDdlEffect) -> &str {
    match effect {
        DeferredDdlEffect::SecondaryIndexBuild(build) => &build.collection,
        DeferredDdlEffect::EngineApply { collection, .. }
        | DeferredDdlEffect::IndexTeardown { collection, .. }
        | DeferredDdlEffect::SortedIndexRegister { collection, .. }
        | DeferredDdlEffect::SortedIndexDrop { collection, .. }
        | DeferredDdlEffect::KvIndexDrop { collection, .. }
        | DeferredDdlEffect::TextIndexBuild { collection, .. }
        | DeferredDdlEffect::TextIndexDrop { collection, .. } => collection,
        DeferredDdlEffect::RetentionPolicyCreated(def)
        | DeferredDdlEffect::RetentionPolicyDropped(def) => &def.collection,
    }
}

async fn run_one(state: &SharedState, effect: DeferredDdlEffect) -> Result<(), DdlError> {
    match effect {
        DeferredDdlEffect::SecondaryIndexBuild(build) => build_secondary_index(state, &build).await,
        DeferredDdlEffect::EngineApply {
            tenant_id,
            database_id,
            collection,
            plan,
            context,
        } => {
            crate::control::server::shared::ddl::engine_apply::apply_in_engine(
                state,
                tenant_id,
                database_id,
                &collection,
                plan,
                &context,
            )
            .await
        }
        DeferredDdlEffect::IndexTeardown {
            tenant_id,
            database_id,
            collection,
            plan,
        } => teardown::dispatch(state, tenant_id, database_id, &collection, plan).await,
        DeferredDdlEffect::SortedIndexRegister {
            tenant_id,
            database_id,
            collection,
            plan,
        } => {
            let target = SortedIndexTarget {
                tenant_id,
                database_id,
                collection: &collection,
            };
            register_in_engine(state, &target, plan, "CREATE SORTED INDEX")
                .await
                .map(|_| ())
        }
        DeferredDdlEffect::SortedIndexDrop {
            tenant_id,
            database_id,
            collection,
            index_name,
        } => {
            let target = SortedIndexTarget {
                tenant_id,
                database_id,
                collection: &collection,
            };
            drop_in_engine(state, &target, &index_name).await
        }
        DeferredDdlEffect::KvIndexDrop {
            tenant_id,
            database_id,
            collection,
            field,
        } => drop_kv_index(state, tenant_id, database_id, &collection, &field).await,
        DeferredDdlEffect::TextIndexBuild {
            tenant_id,
            database_id,
            collection,
            index_name,
        } => build_text_index(state, tenant_id, database_id, &collection, &index_name).await,
        DeferredDdlEffect::TextIndexDrop {
            tenant_id,
            database_id,
            collection,
            index_name,
        } => finish_text_index_drop(state, tenant_id, database_id, &collection, &index_name).await,
        DeferredDdlEffect::RetentionPolicyCreated(def) => {
            super::retention_policy::replicate::apply_created_effects(state, &def).await
        }
        DeferredDdlEffect::RetentionPolicyDropped(def) => {
            super::retention_policy::replicate::apply_dropped_effects(state, &def).await;
            Ok(())
        }
    }
}

/// The COMMIT error for a failed effect. It keeps the effect's SQLSTATE,
/// code, details and cause, the class an autocommit statement reports. The
/// message names the collection.
fn effect_error(collection: &str, error: DdlError) -> crate::Error {
    crate::Error::from(error.in_context(&format!(
        "index DDL on '{collection}' committed, but its engine step failed"
    )))
}

#[cfg(test)]
#[path = "deferred_effects_tests.rs"]
mod tests;
