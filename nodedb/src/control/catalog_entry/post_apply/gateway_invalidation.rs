// SPDX-License-Identifier: BUSL-1.1

//! Gateway plan-cache invalidation for DDL descriptor mutations.
//!
//! The gateway plan cache keys on `(sql_hash, ph_hash, GatewayVersionSet)`.
//! A `GatewayVersionSet` lists `(collection_name, descriptor_version)` pairs
//! extracted from the `PhysicalPlan` by `touched_collections`. A DDL entry
//! requires invalidation only if it changes the observable plan shape for
//! an already-cached plan.

use std::sync::Arc;

use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::state::SharedState;

/// Notify the gateway plan-cache invalidator after a DDL descriptor mutation.
///
/// Extracts the descriptor name and new version from the entry and calls
/// `PlanCacheInvalidator::invalidate`. This is best-effort: if the gateway
/// has not been constructed yet (`gateway_invalidator == None`) the call is
/// a no-op.
///
/// ## Invalidation decision table (exhaustive, no `_ => {}`)
///
/// | Entry kind                              | Invalidate? | Reason |
/// |-----------------------------------------|-------------|--------|
/// | PutCollection / DeactivateCollection    | ✅ yes      | collection schema baked into plan |
/// | PutSequence / DeleteSequence            | ❌ no       | sequences resolved at handler level (pgwire `transaction_cmds.rs`), not in PhysicalPlan |
/// | PutSequenceState                        | ❌ no       | runtime counter state, not plan shape |
/// | PutTrigger / DeleteTrigger              | ❌ no       | triggers dispatched by Event Plane post-execution; no trigger fields in any PhysicalPlan variant |
/// | PutFunction / DeleteFunction            | ❌ no       | functions looked up at eval time, not inlined |
/// | PutProcedure / DeleteProcedure          | ❌ no       | same as functions |
/// | PutSchedule / DeleteSchedule            | ❌ no       | scheduler runs independently |
/// | PutChangeStream / DeleteChangeStream    | ❌ no       | CDC Event Plane concern |
/// | PutUser / DropUser                      | ❌ no       | authz checked at exec time |
/// | PutRole / DeleteRole                    | ❌ no       | same |
/// | PutApiKey / RevokeApiKey                | ❌ no       | same |
/// | PutAuthUser                             | ❌ no       | account status re-read at admission time |
/// | PutMaterializedView / DeleteMaterializedView | ❌ no  | MV definition is its own catalog object; write-path `materialized_sum_sources` is set at collection-register time via PutCollection, not updated by PutMaterializedView independently |
/// | PutContinuousAggregate / DeleteContinuousAggregate | ✅ yes | a read of the aggregate as a relation carries its version under a pseudo-entry |
/// | PutTenant / DeleteTenant                | ❌ no       | tenant identity does not affect plan shape |
/// | PutRlsPolicy / DeleteRlsPolicy          | ❌ no       | `execute_sql` is only called from CDC path (no RLS injection via `inject_rls`); per-session pgwire cache has its own DDL invalidation |
/// | PutRedactionPolicy / DeleteRedactionPolicy | ❌ no    | redaction rules are applied post-scan on the decoded document by role, so they are not baked into `PhysicalPlan` shape; the fail-closed refusal is re-evaluated against the live store on every execution, so no cached plan goes stale either |
/// | PutPermission / DeletePermission        | ❌ no       | permission checked at exec time |
/// | PutScopeGrant / DeleteScopeGrant        | ❌ no       | scope enrichment resolves grants per request against the live store; no scope field in any PhysicalPlan variant |
/// | PutOwner / DeleteOwner                  | ❌ no       | ownership does not affect plan shape |
/// | PutRetentionPolicy / DeleteRetentionPolicy | ✅ yes   | `auto_tier` rewrites a timeseries scan onto tier aggregates, so the policy is baked into the plan |
/// | PutAlertRule / DeleteAlertRule          | ❌ no       | alert rules drive their own eval loop and never enter a PhysicalPlan |
/// | Topic / consumer-group variants         | ❌ no       | Event Plane delivery identities that never enter a PhysicalPlan |
/// | PutArray / DeleteArray                  | ✅ yes      | array schema and routing prefix are baked into the plan |
/// | PutSpatialRefSys                        | ❌ no       | a new code is one no cached plan resolved: planning it failed |
/// | DropSpatialRefSys                       | ✅ yes, all | any cached plan can carry the dropped definition, and no version set names a CRS |
/// | PutCredential / DropCredential          | ❌ no       | a COPY reads the credential row when it runs; no plan carries it |
/// | PutPushProvider / DeletePushProvider    | ❌ no       | push providers never enter a PhysicalPlan |
pub(crate) fn invalidate_gateway_cache_for_entry(entry: &CatalogEntry, shared: &Arc<SharedState>) {
    let Some(inv) = shared.gateway_invalidator.get() else {
        return;
    };
    match entry {
        // ── Collection mutations that change the plan shape ──────────────────
        CatalogEntry::PutCollection(stored) => {
            inv.invalidate(
                &stored.name,
                crate::control::planner::descriptor_set::DescriptorStamp::new(
                    stored.descriptor_version.max(1),
                    stored.incarnation,
                ),
            );
        }
        CatalogEntry::PutCollectionIfAbsent(stored) => {
            inv.invalidate(
                &stored.name,
                crate::control::planner::descriptor_set::DescriptorStamp::new(
                    stored.descriptor_version.max(1),
                    stored.incarnation,
                ),
            );
        }
        CatalogEntry::DeactivateCollection { name, .. } => {
            // Treat deactivation as version 0 (collection gone — any cached
            // plan for it is stale).
            inv.invalidate(
                name,
                crate::control::planner::descriptor_set::DescriptorStamp::version_only(0),
            );
        }
        CatalogEntry::PurgeCollection { name, .. } => {
            // Hard delete: same invalidation semantic as deactivate —
            // any cached plan for this name is stale.
            inv.invalidate(
                name,
                crate::control::planner::descriptor_set::DescriptorStamp::version_only(0),
            );
        }

        // ── Sequence: resolved at handler level, not baked into PhysicalPlan ─
        CatalogEntry::PutSequence(_) => {
            // no-op: sequences resolved in pgwire transaction_cmds.rs before
            // planning; StoredSequence never appears in a PhysicalPlan variant.
        }
        CatalogEntry::DeleteSequence { .. } => {
            // no-op: same reason as PutSequence.
        }
        CatalogEntry::PutSequenceState(_) | CatalogEntry::ReserveSequenceRange { .. } => {
            // no-op: runtime counter state — the planner never reads seq state.
        }

        // ── Trigger: dispatched by Event Plane post-execution ────────────────
        CatalogEntry::PutTrigger(_) => {
            // no-op: triggers are AFTER-fire; no trigger field exists in any
            // PhysicalPlan variant; Event Plane reads the trigger registry
            // directly at fire time.
        }
        CatalogEntry::DeleteTrigger { .. } => {
            // no-op: same as PutTrigger.
        }

        // ── Function / Procedure: looked up at eval time, not inlined ────────
        CatalogEntry::PutFunction(_) => {
            // no-op: UDFs looked up in function_registry at eval time via
            // `wasm/` executor; never inlined into a PhysicalPlan.
        }
        CatalogEntry::DeleteFunction { .. } => {
            // no-op: same as PutFunction.
        }
        CatalogEntry::PutProcedure(_) => {
            // no-op: stored procedures parsed and executed at CALL time via
            // `procedural/executor`; body not baked into any PhysicalPlan.
        }
        CatalogEntry::DeleteProcedure { .. } => {
            // no-op: same as PutProcedure.
        }

        // ── Schedule: cron runs independently of the plan cache ──────────────
        CatalogEntry::PutSchedule(_) => {
            // no-op: ScheduleRegistry drives the scheduler loop; no plan shape
            // changes result from a new/updated schedule definition.
        }
        CatalogEntry::DeleteSchedule { .. } => {
            // no-op: same as PutSchedule.
        }

        // ── Change stream: CDC Event Plane concern ────────────────────────────
        CatalogEntry::PutChangeStream(_) => {
            // no-op: CDC stream definitions route WriteEvents in the Event
            // Plane; they do not alter how a collection's plan is constructed.
        }
        CatalogEntry::DeleteChangeStream { .. } => {
            // no-op: same as PutChangeStream.
        }

        // ── User / Role / ApiKey: authz checked at exec, not baked into plan ─
        CatalogEntry::PutUser(_) => {
            // no-op: user identity checked in credential store at exec time.
        }
        CatalogEntry::DropUser { .. } => {
            // no-op: same as PutUser.
        }
        CatalogEntry::PutRole(_) => {
            // no-op: role membership checked at exec time via RoleStore.
        }
        CatalogEntry::DeleteRole { .. } => {
            // no-op: same as PutRole.
        }
        CatalogEntry::PutApiKey(_) => {
            // no-op: API key checked at connection/exec time via ApiKeyStore.
        }
        CatalogEntry::RevokeApiKey { .. } => {
            // no-op: same as PutApiKey.
        }
        CatalogEntry::PutAuthUser(_) | CatalogEntry::DeleteAuthUser { .. } => {
            // no-op: account status is re-read from the auth-user store on
            // every request by the admission gate, never baked into a plan.
        }

        // ── Materialized view: MV definition is a separate catalog object ────
        CatalogEntry::PutMaterializedView(_) => {
            // no-op: MaterializedView metadata is its own catalog object and
            // does not directly modify any PhysicalPlan. The `materialized_sum_sources`
            // field in DocumentOp::Register is set at collection-register time
            // (driven by PutCollection), not updated independently by
            // PutMaterializedView. Any schema change that affects plans
            // cascades through PutCollection instead.
        }
        CatalogEntry::DeleteMaterializedView { .. } => {
            // no-op: same as PutMaterializedView.
        }
        CatalogEntry::PutStreamingMaterializedView(def) => {
            inv.invalidate(
                &crate::control::gateway::version_set::streaming_mv_version_key(
                    def.database_id.as_u64(),
                    def.tenant_id,
                    &def.name,
                ),
                crate::control::planner::descriptor_set::DescriptorStamp::version_only(
                    def.created_at.max(1),
                ),
            );
        }
        CatalogEntry::DeleteStreamingMaterializedView {
            database_id,
            tenant_id,
            name,
            ..
        } => {
            inv.invalidate(
                &crate::control::gateway::version_set::streaming_mv_version_key(
                    *database_id,
                    *tenant_id,
                    name,
                ),
                crate::control::planner::descriptor_set::DescriptorStamp::version_only(0),
            );
        }

        // ── Continuous aggregate: read as a relation through a provider scan ─
        // A plan that reads the aggregate carries its version under a
        // pseudo-entry, so a change evicts the plans keyed on the old one.
        CatalogEntry::PutContinuousAggregate(stored) => {
            inv.invalidate(
                &crate::control::gateway::version_set::continuous_aggregate_version_key(
                    stored.database_id,
                    stored.tenant_id,
                    &stored.name,
                ),
                crate::control::planner::descriptor_set::DescriptorStamp::version_only(
                    stored.modification_hlc.wall_ns.max(1),
                ),
            );
        }
        CatalogEntry::DeleteContinuousAggregate {
            database_id,
            tenant_id,
            name,
            ..
        } => {
            inv.invalidate(
                &crate::control::gateway::version_set::continuous_aggregate_version_key(
                    *database_id,
                    *tenant_id,
                    name,
                ),
                crate::control::planner::descriptor_set::DescriptorStamp::version_only(0),
            );
        }

        // ── Tenant: identity does not affect plan shape ───────────────────────
        CatalogEntry::PutTenant(_) | CatalogEntry::PutTenantWithAdmin { .. } => {
            // no-op: tenant identity used for quota enforcement at exec time.
        }
        CatalogEntry::DeleteTenant { .. } => {
            // no-op: same as PutTenant.
        }

        // ── RLS policy: execute_sql callers (CDC) do not inject RLS ──────────
        CatalogEntry::PutRlsPolicy(_) => {
            // no-op: the gateway execute_sql path (CDC consume_remote) calls
            // plan_sql without RLS injection; per-session pgwire plan cache
            // has its own DDL-aware invalidation that handles RLS changes.
        }
        CatalogEntry::DeleteRlsPolicy { .. } => {
            // no-op: same as PutRlsPolicy.
        }

        // ── Redaction policy: applied post-scan, not baked into plan shape ───
        CatalogEntry::PutRedactionPolicy(_) => {
            // no-op: redaction rules are applied post-scan on the decoded
            // document by role, so they are not baked into `PhysicalPlan`
            // shape and need no gateway cache invalidation. The fail-closed
            // refusal for the shapes masking cannot cover is likewise
            // re-evaluated against the live store on every execution, cached
            // plan or not, so no plan cache goes stale on a policy write.
        }
        CatalogEntry::DeleteRedactionPolicy { .. } => {
            // no-op: same as PutRedactionPolicy.
        }

        // ── Permission / Owner: not baked into plan ───────────────────────────
        CatalogEntry::PutPermission(_) => {
            // no-op: permission grants checked at exec time via PermissionStore.
        }
        CatalogEntry::DeletePermission { .. } => {
            // no-op: same as PutPermission.
        }
        CatalogEntry::PutScopeGrant(_) => {
            // no-op: scope grants are resolved per request by scope
            // enrichment against the live store, so they are not baked into
            // `PhysicalPlan` shape and no cached plan goes stale on a write.
        }
        CatalogEntry::DeleteScopeGrant { .. } => {
            // no-op: same as PutScopeGrant.
        }
        // ── Index registry: index availability changes plan shape ────────────
        CatalogEntry::PutIndexRecord(record) => {
            // A newly registered index makes IndexLookup / vector-search
            // rewrites reachable for this collection; cached scans predate it.
            inv.invalidate(
                &record.collection,
                crate::control::planner::descriptor_set::DescriptorStamp::version_only(0),
            );
        }
        CatalogEntry::DeleteIndexRecord { collection, .. } => {
            // A cached plan still holding an IndexLookup against the dropped
            // index reads an index the engine no longer has.
            inv.invalidate(
                collection,
                crate::control::planner::descriptor_set::DescriptorStamp::version_only(0),
            );
        }

        CatalogEntry::PutOwner(_) => {
            // no-op: ownership does not influence plan structure.
        }
        CatalogEntry::DeleteOwner { .. } => {
            // no-op: same as PutOwner.
        }

        // ── Synonym group: registry-only change, no plan shape effect ─────────
        CatalogEntry::PutSynonymGroup(_) => {
            // no-op: synonym expansion happens at query time via the registry;
            // it does not alter the plan structure cached in the gateway.
        }
        CatalogEntry::DeleteSynonymGroup { .. } => {
            // no-op: same as PutSynonymGroup.
        }

        // ── Custom type: registry-only change, no plan shape effect ───────────
        CatalogEntry::PutCustomType(_) => {
            // no-op: type resolution happens at query time via the registry.
        }
        CatalogEntry::DeleteCustomType { .. } => {
            // no-op: same as PutCustomType.
        }

        // ── Database: descriptor and grants do not affect plan shape ──────────
        CatalogEntry::PutDatabase(_) => {
            // no-op: database descriptors are resolved at session bind, not
            // baked into cached plans.
        }
        CatalogEntry::DeleteDatabase { .. } => {
            // no-op: same as PutDatabase.
        }
        CatalogEntry::PutDatabaseGrant { .. } => {
            // no-op: database grants are checked at session bind, not in plans.
        }
        CatalogEntry::DeleteDatabaseGrant { .. } => {
            // no-op: same as PutDatabaseGrant.
        }
        CatalogEntry::PutOidcProvider(_) => {
            // no-op: OIDC providers are auth-layer concerns; they do not
            // affect the gateway plan cache shape.
        }
        CatalogEntry::DeleteOidcProvider { .. } => {
            // no-op: same as PutOidcProvider.
        }
        CatalogEntry::CloneDatabase { .. } => {
            // no-op: the new database has no cached plans yet; the source
            // database's plans are unaffected by the clone operation.
        }
        CatalogEntry::RecordWalTombstone { .. } => {
            // WAL replay barrier only; no plan shape is affected.
        }
        CatalogEntry::PruneCollectionPurgeLog { .. } => {
            // Sync purge records only; no plan shape is affected.
        }
        CatalogEntry::PutDatabaseQuota { .. } | CatalogEntry::DeleteDatabaseQuota { .. } => {
            // no-op: quotas gate admission and memory at exec time; they do
            // not change plan shape.
        }
        CatalogEntry::PutEmergencyLockdown { .. }
        | CatalogEntry::ClearEmergencyLockdown
        | CatalogEntry::PutRecoveryKey { .. }
        | CatalogEntry::ClearRecoveryKey
        | CatalogEntry::PutBlacklistEntry { .. }
        | CatalogEntry::DeleteBlacklistEntry { .. } => {
            // no-op: a lockdown gates admission, not plan shape.
        }
        CatalogEntry::PutTenantQuota { .. } | CatalogEntry::DeleteTenantQuota { .. } => {
            // no-op: same as the database-scoped quota variants.
        }
        CatalogEntry::PutScopeQuota(_) | CatalogEntry::DeleteScopeQuota { .. } => {
            // no-op: token quotas gate dispatch admission, not plan shape.
        }
        CatalogEntry::PutRetentionPolicy(def) => {
            // `auto_tier` rewrites a scan onto tier aggregates, so the policy
            // is baked into the plan. Version 0 evicts every cached plan.
            inv.invalidate(
                &def.collection,
                crate::control::planner::descriptor_set::DescriptorStamp::version_only(0),
            );
        }
        CatalogEntry::DeleteRetentionPolicy { collection, .. } => {
            // Dropping the policy removes any tier rewrite from the plan.
            inv.invalidate(
                collection,
                crate::control::planner::descriptor_set::DescriptorStamp::version_only(0),
            );
        }
        CatalogEntry::PutAlertRule(_) | CatalogEntry::DeleteAlertRule { .. } => {
            // no-op: alert rules run their own eval loop and never enter a
            // query plan.
        }
        CatalogEntry::CreateTopicIfAbsent(_)
        | CatalogEntry::DeleteTopicWithConsumerGroups { .. }
        | CatalogEntry::PutConsumerGroupIfAbsent(_)
        | CatalogEntry::DeleteConsumerGroup { .. }
        | CatalogEntry::CommitConsumerOffsets(_) => {
            // no-op: topics and consumer groups are Event Plane delivery
            // identities and never enter a query plan.
        }
        CatalogEntry::PutBackupScheduleMark(_) => {
            // no-op: a backup schedule mark never enters a query plan.
        }
        CatalogEntry::PutMirrorCutState { .. } => {
            // no-op: the read gate reads the row when a statement runs.
        }
        CatalogEntry::StepMirrorStatus { .. } | CatalogEntry::ClaimMirrorDatabase(_) => {
            // no-op: every gate reads the fence or the row when a statement runs.
        }
        CatalogEntry::RebootstrapMirror { entries, .. } => {
            for sub in entries {
                invalidate_gateway_cache_for_entry(sub, shared);
            }
        }
        CatalogEntry::AdoptDeactivationTime { .. } => {
            // no-op: inactive collection retention clock updates do not alter plan shape.
        }
        CatalogEntry::PutMirrorPin(_) | CatalogEntry::DeleteMirrorPin { .. } => {
            // no-op: a retention pin never enters a query plan.
        }
        CatalogEntry::PutSpatialRefSys(_) => {
            // no-op: no cached plan resolved a code before it was defined.
        }
        CatalogEntry::PutCredential(_) | CatalogEntry::DropCredential { .. } => {
            // no-op: a COPY reads the credential row when it runs.
        }
        CatalogEntry::PutPushProvider(_) | CatalogEntry::DeletePushProvider { .. } => {
            // no-op: push providers never enter a query plan.
        }
        CatalogEntry::DropSpatialRefSys { .. } => {
            // A plan resolves a CRS to its definition at planning time, so
            // a cached plan can still transform with the dropped one.
            inv.invalidate_all();
        }
        CatalogEntry::PutCheckpoint(_)
        | CatalogEntry::DeleteCheckpoint { .. }
        | CatalogEntry::CompactHistory { .. } => {
            // no-op: a checkpoint names a version vector and never enters a
            // query plan.
        }
        CatalogEntry::PutVectorModel(_)
        | CatalogEntry::DeleteVectorModel { .. }
        | CatalogEntry::PutVectorIndexParams(_)
        | CatalogEntry::DeleteVectorIndexParams { .. } => {
            // no-op: vector build parameters are read by the Data Plane index,
            // never by a cached plan.
        }
        CatalogEntry::PutCloneCopyup { .. }
        | CatalogEntry::PutCloneTombstone { .. }
        | CatalogEntry::PutKvCloneTombstone { .. } => {
            // no-op: a clone read consults these rows at execution, never
            // through a cached plan.
        }
        CatalogEntry::PutCloneSourceDrain(_) | CatalogEntry::DeleteCloneSourceDrain { .. } => {
            // no-op: drain claims reach no plan.
        }
        CatalogEntry::PutArray(stored) => {
            // An array plan carries its schema and routing prefix under
            // `array_version_key`. Version 0 evicts every cached plan for it.
            inv.invalidate(
                &crate::control::gateway::version_set::array_version_key(
                    stored.array_id.database_id.as_u64(),
                    stored.array_id.tenant_id.as_u64(),
                    &stored.name,
                ),
                crate::control::planner::descriptor_set::DescriptorStamp::version_only(0),
            );
        }
        CatalogEntry::DeleteArray {
            database_id,
            tenant_id,
            name,
            ..
        } => {
            inv.invalidate(
                &crate::control::gateway::version_set::array_version_key(
                    *database_id,
                    *tenant_id,
                    name,
                ),
                crate::control::planner::descriptor_set::DescriptorStamp::version_only(0),
            );
        }
        CatalogEntry::PutColumnStats(rows) => {
            // The join and aggregate cost models read these rows, so a cached
            // plan carries the previous figures. Version 0 evicts every plan
            // over the collection.
            if let Some(first) = rows.first() {
                inv.invalidate(
                    &first.collection,
                    crate::control::planner::descriptor_set::DescriptorStamp::version_only(0),
                );
            }
        }
        CatalogEntry::MoveTenantCutover { collections, .. } => {
            // Invalidate cached plans for each collection that moved databases.
            // This forces re-planning on the next query touching those collections.
            for coll in collections.iter() {
                inv.invalidate(
                    &coll.name,
                    crate::control::planner::descriptor_set::DescriptorStamp::new(
                        coll.descriptor_version.max(1),
                        coll.incarnation,
                    ),
                );
            }
        }
    }
}

/// Matchstick tests for `invalidate_gateway_cache_for_entry`.
///
/// The primary correctness guarantee is **compile-time exhaustiveness**: the
/// match in `post_apply::invalidate_gateway_cache_for_entry` has no `_ => {}`
/// catch-all, so adding a new `CatalogEntry` variant without handling it is a
/// compile error. These tests verify the **runtime behavior** — that the two
/// collection-level variants cause cache eviction and every other variant is a
/// no-op.
///
/// # Coverage strategy
///
/// Every variant is exercised either directly (using its concrete type) or via
/// the Delete/* variants (which share a `{ tenant_id, name }` shape and are
/// the simplest to construct without dependencies on complex nested types).
/// Complex `Put*` variants that wrap a Box<Stored*> with many required fields
/// are exercised by their corresponding `Delete*` counterpart — the match arm
/// for the Put variant is structurally identical (`// no-op`) and the compiler
/// guarantees both arms are present.
#[cfg(test)]
#[path = "gateway_invalidation_tests.rs"]
mod tests;
