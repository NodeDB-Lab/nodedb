// SPDX-License-Identifier: BUSL-1.1

//! Post-dispatch usage metering: attribute a completed [`PhysicalTask`] to
//! its collection/engine/operation and record it against the caller's usage
//! bucket.
//!
//! [`PhysicalTask`]: nodedb_physical::physical_task::PhysicalTask

use std::sync::Arc;

use crate::bridge::envelope::{PhysicalPlan, Response, Status};
use crate::control::security::auth_context::AuthContext;
use crate::control::security::identity::{Permission, required_permission};
use crate::control::security::metering::access::UsageAccess;
use crate::control::security::metering::counter::UsageEvent;
use crate::control::security::permission::parse_permission;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::server::shared::plan_util::{metered_collections, plan_engine};
use crate::control::state::SharedState;
use nodedb_types::calvin::EngineTag;

/// Map an [`EngineTag`] to its stable metering dimension string. Exhaustive
/// over every variant so a new engine forces this mapping to be updated
/// rather than silently billing under a wrong or missing label.
fn engine_tag_str(tag: EngineTag) -> &'static str {
    match tag {
        EngineTag::Vector => "vector",
        EngineTag::Graph => "graph",
        EngineTag::Document => "document",
        EngineTag::Kv => "kv",
        EngineTag::Text => "text",
        EngineTag::Columnar => "columnar",
        EngineTag::Timeseries => "timeseries",
        EngineTag::Spatial => "spatial",
        EngineTag::Crdt => "crdt",
        EngineTag::Query => "query",
        EngineTag::Meta => "meta",
        EngineTag::Array => "array",
        EngineTag::ClusterArray => "cluster_array",
    }
}

/// Map a physical plan to the metering `operation` cost-table key (see
/// `MeteringConfig::operation_costs`). Shared with the rate-limiter's
/// operation classification so the two never silently diverge and mis-bill.
pub(crate) fn operation_for_plan(plan: &PhysicalPlan) -> &'static str {
    match plan {
        PhysicalPlan::Vector(_) => "vector_search",
        PhysicalPlan::Graph(_) => "graph_hop",
        PhysicalPlan::Document(_) => "document_scan",
        PhysicalPlan::Kv(_) => "kv_scan",
        PhysicalPlan::Text(_) => "text_search",
        PhysicalPlan::Columnar(_) | PhysicalPlan::Timeseries(_) | PhysicalPlan::Spatial(_) => {
            "document_scan"
        }
        PhysicalPlan::Crdt(_) => "point_get",
        PhysicalPlan::Query(_) => "aggregate",
        PhysicalPlan::Meta(_)
        | PhysicalPlan::Array(_)
        | PhysicalPlan::ClusterArray(_)
        | PhysicalPlan::ClusterEvent(_) => "sql",
    }
}

/// The metering-relevant shape of a [`PhysicalPlan`], captured before
/// dispatch consumes the plan by value. Avoids `plan.clone()`-ing payloads
/// (vector floats, row upserts) that metering never reads.
pub(crate) struct PlanMeteringInfo {
    /// First-seen order, no duplicates. A KV `TransferItem` writes two
    /// collections in one plan; attributing only the first leaves it unbilled.
    collections: Vec<String>,
    engine: EngineTag,
    operation: &'static str,
    /// Carried alongside `operation` rather than re-derived: `operation` is a
    /// coarse cost-table key several plan shapes share, the wrong input for
    /// deciding which scopes a request needs and for telling a read from a
    /// write.
    permission: Permission,
}

impl PlanMeteringInfo {
    /// Every collection this dispatch attributes to. Empty for
    /// cluster/algo/meta plans with no user-facing collection.
    pub(crate) fn collections(&self) -> &[String] {
        &self.collections
    }

    /// The [`Permission`] this dispatch required.
    pub(crate) fn permission(&self) -> Permission {
        self.permission
    }

    /// Whether this dispatch counts as a read or as a write.
    pub(crate) fn access(&self) -> UsageAccess {
        self.permission.into()
    }

    /// Extract `plan`'s metering shape. Call only when metering is enabled —
    /// it clones the collection name.
    pub(crate) fn extract(plan: &PhysicalPlan) -> Self {
        Self {
            collections: metered_collections(plan),
            engine: plan_engine(plan),
            operation: operation_for_plan(plan),
            permission: required_permission(plan),
        }
    }

    /// Build a metering shape directly, for dispatch doors with no
    /// [`PhysicalPlan`] to extract from — e.g. whole-tenant backup/restore,
    /// which operates on a tenant, not a single collection's plan.
    pub(crate) fn for_collection(
        collection: String,
        engine: EngineTag,
        operation: &'static str,
        permission: Permission,
    ) -> Self {
        Self {
            collections: vec![collection],
            engine,
            operation,
            permission,
        }
    }
}

/// Does `scope_name`'s grant set cover `permission` on `collection`? A grant
/// covers it when permission matches and collection is exact or `"*"`.
/// Permission strings parse via [`parse_permission`] for alias resolution.
pub(crate) fn scope_covers_request(
    state: &SharedState,
    scope_name: &str,
    permission: Permission,
    collection: &str,
) -> bool {
    state
        .scope_defs
        .resolve(scope_name)
        .into_iter()
        .any(|(perm_str, coll)| {
            parse_permission(&perm_str) == Some(permission) && (coll == "*" || coll == collection)
        })
}

/// Charge `tokens` against every quota scope `grantee_id` holds that covers this
/// request (see [`scope_covers_request`]). Two covering scopes are both charged
/// the full amount — each is an independent ledger.
fn charge_quota_for_held_scopes(
    state: &SharedState,
    auth: &AuthContext,
    info: &PlanMeteringInfo,
    collection: &str,
    tokens: u64,
    now_secs: u64,
) {
    let effective = state.scope_grants.effective_scopes(&auth.id, &auth.org_ids);
    for scope_name in &effective {
        if scope_covers_request(state, scope_name, info.permission, collection) {
            state
                .quota_manager
                .record_usage(scope_name, &auth.id, tokens, now_secs);
        }
    }
}

/// Meter one completed [`PhysicalTask`](nodedb_physical::physical_task::PhysicalTask)
/// dispatch, per-task not per-statement. Call only on the success path;
/// no-ops when disabled, internal-service, or the plan has no collection.
pub(crate) fn meter_dispatch(
    state: &SharedState,
    scope: &RequestAuthScope<'_>,
    info: &PlanMeteringInfo,
    rows: Option<u64>,
) {
    if !state.metering_config.enabled {
        return;
    }
    if scope.identity().is_internal_service() {
        return;
    }
    if info.collections.is_empty() {
        return;
    }
    let engine = engine_tag_str(info.engine);
    let operation = info.operation;
    let operation_cost = state
        .metering_config
        .operation_costs
        .get(operation)
        .copied()
        .unwrap_or(1);
    // Never charge zero: even a point-get miss performed a lookup.
    let tokens = operation_cost.saturating_mul(rows.unwrap_or(1).max(1));

    let now_secs = crate::control::security::time::now_secs();
    // One charge per collection the plan writes into.
    for collection in &info.collections {
        charge_quota_for_held_scopes(state, scope.auth(), info, collection, tokens, now_secs);
        state.usage_counter.record(&UsageEvent {
            auth_user_id: scope.auth().id.clone(),
            org_id: scope.auth().org_id.clone().unwrap_or_default(),
            tenant_id: scope.tenant_id().as_u64(),
            collection: collection.clone(),
            engine: engine.to_string(),
            operation: operation.to_string(),
            access: info.access(),
            tokens,
            // Filled in by `UsageCounter::drain`, not the caller.
            timestamp_secs: 0,
        });
    }
}

/// Meter an in-transaction `Staged` write's dispatch. The overlay write is
/// real engine work performed now — COMMIT decides durability, not
/// billability, so this meters here, not at COMMIT replay. `rows: None`.
pub(crate) fn meter_staged_write(
    state: &SharedState,
    scope: &RequestAuthScope<'_>,
    plan: &PhysicalPlan,
    resp: &Response,
) {
    if resp.status != Status::Ok || !state.metering_config.enabled {
        return;
    }
    let info = PlanMeteringInfo::extract(plan);
    meter_dispatch(state, scope, &info, None);
}

/// Meter one non-stageable buffered write, replayed durably at COMMIT.
/// `InTxnRoute::Buffered` dispatches nothing until COMMIT replays it. Call
/// only after the buffered batch's COMMIT dispatch succeeded.
pub(crate) fn meter_buffered_write(
    state: &SharedState,
    scope: &RequestAuthScope<'_>,
    plan: &PhysicalPlan,
) {
    if !state.metering_config.enabled {
        return;
    }
    let info = PlanMeteringInfo::extract(plan);
    meter_dispatch(state, scope, &info, None);
}

/// A metering accumulator for a streaming response, live for the whole stream.
/// Unlike [`meter_dispatch`], rows accumulate via [`Self::add_rows`] and are
/// recorded as one usage event when this guard drops.
pub(crate) struct DetachedMeterGuard {
    state: Arc<SharedState>,
    auth_user_id: String,
    org_id: String,
    tenant_id: u64,
    collection: String,
    engine: &'static str,
    operation: &'static str,
    access: UsageAccess,
    rows: u64,
    /// Covering scopes (see [`scope_covers_request`]) filtered once at
    /// construction — coverage depends only on `info`, fixed at construction,
    /// so filtering here changes nothing about which scopes end up charged.
    quota_scopes: std::collections::HashSet<String>,
}

impl DetachedMeterGuard {
    /// Build a guard for `info`, or `None` when nothing should be metered —
    /// mirrors [`meter_dispatch`]'s own gating.
    pub(crate) fn new(
        state: &Arc<SharedState>,
        scope: &RequestAuthScope<'_>,
        info: &PlanMeteringInfo,
    ) -> Option<Self> {
        if !state.metering_config.enabled || scope.identity().is_internal_service() {
            return None;
        }
        // A streamed response reads exactly one collection; multi-collection shapes are KV writes.
        let collection = info.collections.first().cloned()?;
        let held = state
            .scope_grants
            .effective_scopes(&scope.auth().id, &scope.auth().org_ids);
        let quota_scopes = held
            .into_iter()
            .filter(|scope_name| {
                scope_covers_request(state, scope_name, info.permission, &collection)
            })
            .collect();
        Some(Self {
            state: Arc::clone(state),
            auth_user_id: scope.auth().id.clone(),
            org_id: scope.auth().org_id.clone().unwrap_or_default(),
            tenant_id: scope.tenant_id().as_u64(),
            collection,
            engine: engine_tag_str(info.engine),
            operation: info.operation,
            access: info.access(),
            rows: 0,
            quota_scopes,
        })
    }

    /// Record that `n` more rows were actually written to the client.
    pub(crate) fn add_rows(&mut self, n: u64) {
        self.rows += n;
    }
}

impl Drop for DetachedMeterGuard {
    fn drop(&mut self) {
        let operation_cost = self
            .state
            .metering_config
            .operation_costs
            .get(self.operation)
            .copied()
            .unwrap_or(1);
        // Never charge zero: a closed stream still performed a lookup.
        let tokens = operation_cost.saturating_mul(self.rows.max(1));
        let now_secs = crate::control::security::time::now_secs();
        for scope_name in &self.quota_scopes {
            self.state
                .quota_manager
                .record_usage(scope_name, &self.auth_user_id, tokens, now_secs);
        }
        self.state.usage_counter.record(&UsageEvent {
            auth_user_id: self.auth_user_id.clone(),
            org_id: self.org_id.clone(),
            tenant_id: self.tenant_id,
            collection: self.collection.clone(),
            engine: self.engine.to_string(),
            operation: self.operation.to_string(),
            access: self.access,
            tokens,
            timestamp_secs: 0,
        });
    }
}

#[cfg(test)]
#[path = "metering_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "metering_access_tests.rs"]
mod access_tests;
