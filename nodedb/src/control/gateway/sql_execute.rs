// SPDX-License-Identifier: BUSL-1.1

//! SQL-text gateway execution with descriptor-version-aware plan caching.

use std::sync::Arc;

use tracing::debug;

use crate::Error;
use crate::control::server::shared::clone_write::CloneCheckedTask;
use nodedb_physical::physical_plan::PhysicalPlan;

use super::admit::{Admitted, admit};
use super::core::{Gateway, QueryContext};
use super::lowered_plan::LoweredPlan;
use super::plan_cache::{PlanCacheKey, SqlKey, hash_placeholder_types, hash_sql};
use super::version_set::{
    array_of_key, continuous_aggregate_of_key, permission_tree_version_key, rls_version_key,
};

impl Gateway {
    /// Execute SQL through the two-phase, descriptor-version-aware plan cache.
    ///
    /// `plan_fn` runs at most once on a cache miss. `authorize_fn` clone-checks
    /// and authorizes the exact plan — the cached plan or the newly planned
    /// value — the same way every other dispatch entry point does.
    ///
    /// `plan_fn` returns the plan together with its
    /// [`nodedb_sql::types::PlanCacheEligibility`] verdict. A `DataDependent`
    /// plan enters neither the plan cache nor the version-set side cache, so
    /// the next execution re-plans and re-evaluates its volatile calls.
    pub async fn execute_sql<Authorize, AuthorizeFut>(
        &self,
        ctx: &QueryContext,
        sql: &str,
        placeholder_types: &[&str],
        plan_fn: impl FnOnce() -> Result<LoweredPlan, Error>,
        authorize_fn: Authorize,
    ) -> Result<Vec<Vec<u8>>, Error>
    where
        Authorize: Fn(PhysicalPlan) -> AuthorizeFut,
        AuthorizeFut: std::future::Future<Output = Result<CloneCheckedTask, Error>>,
    {
        let sql_hash = hash_sql(sql);
        let ph_hash = hash_placeholder_types(placeholder_types);
        let tenant_id = ctx.tenant_id.as_u64();
        let database_id = ctx.database_id.as_u64();
        let sql_key = SqlKey {
            tenant_id,
            database_id,
            sql_text_hash: sql_hash,
            placeholder_types_hash: ph_hash,
        };

        // Recover the prior version set, verify it against current catalog
        // descriptors, then use the complete cache key only while current.
        if let Some(stored_vs) = self.plan_cache.lookup_version_set(&sql_key) {
            let shared = self.shared()?;
            let catalog = shared.credentials.catalog();
            let tenant_id = ctx.tenant_id.as_u64();
            // Read before reverify runs, not derived per-name inside it: both
            // pseudo-entries share one live tenant snapshot the same way the
            // real collection entries share one catalog snapshot.
            let permission_tree_version =
                crate::control::security::auth_fence::permission_view(&shared, ctx.tenant_id)
                    .await?
                    .tenant_version(tenant_id);
            let rls_version = shared.rls.tenant_version(tenant_id);
            let ptree_key = permission_tree_version_key(tenant_id);
            let rls_key = rls_version_key(tenant_id);
            let current_vs = stored_vs.reverify(|name| {
                if name == ptree_key.as_str() {
                    return Ok(permission_tree_version);
                }
                if name == rls_key.as_str() {
                    return Ok(rls_version);
                }
                if let Some(array) = array_of_key(name, ctx.database_id.as_u64(), tenant_id) {
                    return Ok(super::version_set::array_version(
                        &shared.array_catalog,
                        ctx.database_id.as_u64(),
                        tenant_id,
                        array,
                    ));
                }
                if let Some(aggregate) =
                    continuous_aggregate_of_key(name, ctx.database_id.as_u64(), tenant_id)
                {
                    return super::version_set::continuous_aggregate_version(
                        catalog,
                        ctx.database_id.as_u64(),
                        tenant_id,
                        aggregate,
                    );
                }
                super::version_set::collection_version(catalog, ctx.database_id, tenant_id, name)
            })?;
            if current_vs == stored_vs {
                let full_key = PlanCacheKey {
                    tenant_id,
                    database_id,
                    sql_text_hash: sql_hash,
                    placeholder_types_hash: ph_hash,
                    version_set: stored_vs.clone(),
                };
                if let Some(cached_plan) = self.plan_cache.get(&full_key) {
                    debug!(sql = %sql, "gateway: plan cache hit (two-phase)");
                    let checked = authorize_fn(cached_plan.as_ref().clone()).await?;
                    return self.execute_admitted(ctx, checked, stored_vs).await;
                }
            }
        }

        let lowered = plan_fn()?;
        let cacheable = lowered.is_cacheable();
        let plan = lowered.plan;
        let actual_vs = self
            .collect_version_set(&plan, ctx.tenant_id.as_u64(), ctx.database_id)
            .await?;

        // A volatile plan froze its `nextval` / `now()` / UUID values while it
        // was built. Admitting it replays this execution's values into
        // every later one, so it skips both caches and re-plans next time.
        // The side cache is skipped too: its entry is pruned only alongside the
        // plan entry it maps to, so storing one without a plan leaves an orphan
        // that survives every DDL invalidation and buys no hit.
        if cacheable {
            let actual_key = PlanCacheKey {
                tenant_id,
                database_id,
                sql_text_hash: sql_hash,
                placeholder_types_hash: ph_hash,
                version_set: actual_vs.clone(),
            };
            self.plan_cache
                .insert_version_set(sql_key, actual_vs.clone());
            self.plan_cache.insert(actual_key, Arc::new(plan.clone()));
        }

        let checked = authorize_fn(plan.clone()).await?;
        self.execute_admitted(ctx, checked, actual_vs).await
    }

    /// Run `checked` under `version_set`. A write that resolves before it is
    /// proposed resolves here instead.
    async fn execute_admitted(
        &self,
        ctx: &QueryContext,
        checked: CloneCheckedTask,
        version_set: super::version_set::GatewayVersionSet,
    ) -> Result<Vec<Vec<u8>>, Error> {
        let shared = self.shared()?;
        match admit(&shared, ctx, checked).await? {
            Admitted::Resolved(outcome) => Ok(outcome.payloads),
            Admitted::Route {
                plan,
                user_roles,
                lease: _lease,
            } => self
                .execute_with_version_set(ctx, *plan, version_set, &user_roles)
                .await
                .map(|outcome| outcome.payloads),
        }
    }
}
