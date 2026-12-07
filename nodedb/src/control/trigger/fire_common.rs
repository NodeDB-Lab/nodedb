// SPDX-License-Identifier: BUSL-1.1

//! Shared trigger evaluation logic: WHEN clause evaluation, body execution.
//!
//! Used by BEFORE, AFTER, and INSTEAD OF trigger fire paths.

use std::collections::HashMap;

use tracing::{info, warn};

use crate::control::planner::procedural::executor::bindings::RowBindings;
use crate::control::planner::procedural::executor::core::{
    AtomicBody, CrossShardOrigin, MAX_CASCADE_DEPTH, StatementExecutor,
};
use crate::control::security::catalog::trigger_types::{StoredTrigger, TriggerSecurity};
use crate::control::security::identity::{AuthenticatedIdentity, Role};
use crate::control::server::shared::session::DmlTxnCtx;
use crate::control::state::SharedState;
use crate::types::TenantId;

/// Check cascade depth and return a clear error if exceeded.
pub fn check_cascade_depth(cascade_depth: u32, collection: &str) -> crate::Result<()> {
    if cascade_depth >= MAX_CASCADE_DEPTH {
        return Err(crate::Error::BadRequest {
            detail: format!(
                "trigger cascade depth exceeded ({MAX_CASCADE_DEPTH}): \
                 possible infinite loop on collection '{collection}'"
            ),
        });
    }
    Ok(())
}

/// Parameters for [`fire_triggers`].
pub struct FireTriggersParams<'a> {
    /// Shared server state (block cache, dispatcher, routing).
    pub state: &'a SharedState,
    /// Caller identity (used unless a trigger is SECURITY DEFINER).
    pub identity: &'a AuthenticatedIdentity,
    /// Tenant scope for trigger execution.
    pub tenant_id: TenantId,
    /// Collection whose write fired these triggers.
    pub collection: &'a str,
    /// Triggers to run, in registration order.
    pub triggers: &'a [StoredTrigger],
    /// Row bindings (OLD/NEW) for WHEN evaluation and body substitution.
    pub bindings: &'a RowBindings,
    /// Current cascade depth, for infinite-loop protection.
    pub cascade_depth: u32,
    /// Cross-shard origin context (Event-Plane fire path only; `None`
    /// otherwise). Propagated into each trigger body's executor so that DML
    /// against a remote-homed collection is dispatched to the owning node.
    pub cross_shard_origin: Option<CrossShardOrigin>,
    /// What a failing trigger does to the triggers queued behind it.
    pub on_error: FireErrorPolicy,
    /// The triggering statement's transaction, which a synchronous body
    /// joins. `None` on the Event Plane: each body runs its own transaction.
    pub joined: Option<&'a DmlTxnCtx<'a>>,
}

/// What happens to the remaining triggers when one of them fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FireErrorPolicy {
    /// Stop at the first failure. The in-transaction fire paths (BEFORE,
    /// INSTEAD OF, and AFTER in SYNC or DEFERRED mode) use this: their
    /// caller's transaction is already doomed, so running the triggers behind
    /// the failure only adds writes to a statement that will not stand.
    Abort,
    /// Run every trigger and report each outcome. The Event Plane uses this:
    /// its triggers share no transaction, so one failing must not silently
    /// cancel its siblings — they never run at all, since a retry
    /// re-fires only the trigger that failed.
    Continue,
}

/// One trigger's outcome within a single fire pass.
pub struct TriggerOutcome {
    /// The trigger that ran, named so a failure can be retried on its own.
    pub trigger_name: String,
    /// The failure, when the body did not execute to completion. A body that
    /// committed owes nothing more: its cross-node writes committed with it.
    pub error: Option<crate::Error>,
}

/// Per-trigger outcomes of one fire pass, in registration order.
///
/// Triggers skipped by a WHEN clause or an unparsable body are absent: they
/// did not run and there is nothing to retry.
#[derive(Default)]
pub struct FireReport {
    refusal: Option<crate::Error>,
    outcomes: Vec<TriggerOutcome>,
}

impl FireReport {
    /// A pass that refused before any trigger ran — currently only a cascade
    /// depth stop.
    ///
    /// The failure belongs to the pass rather than to any one trigger, and
    /// re-running it hits the same depth again, so a refusal is terminal:
    /// it is reported, never retried.
    pub fn from_precondition(error: crate::Error) -> Self {
        Self {
            refusal: Some(error),
            outcomes: Vec::new(),
        }
    }

    /// A pass with the given per-trigger outcomes.
    #[cfg(test)]
    pub(crate) fn from_outcomes(outcomes: Vec<TriggerOutcome>) -> Self {
        Self {
            refusal: None,
            outcomes,
        }
    }

    /// The whole-pass refusal, when the pass never reached its triggers.
    pub fn refusal(&self) -> Option<&crate::Error> {
        self.refusal.as_ref()
    }

    /// Every trigger that failed, in registration order. A refused pass
    /// yields nothing — no individual trigger ran.
    pub fn into_failures(self) -> impl Iterator<Item = TriggerOutcome> {
        self.outcomes
            .into_iter()
            .filter(|outcome| outcome.error.is_some())
    }

    /// Collapse to the first failure — the all-or-nothing contract every
    /// in-transaction caller needs.
    pub fn into_result(self) -> crate::Result<()> {
        if let Some(refusal) = self.refusal {
            return Err(refusal);
        }
        match self.outcomes.into_iter().find_map(|outcome| outcome.error) {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

/// Execute a list of triggers with the given bindings.
///
/// Evaluates WHEN clauses, parses trigger bodies, and executes each
/// matching trigger body through the statement executor.
///
/// Handles SECURITY DEFINER: when a trigger has `security = Definer`,
/// the executor runs with the trigger owner's identity instead of the caller's.
/// Tenant boundary is enforced — DEFINER identity always uses the trigger's tenant.
pub async fn fire_triggers(params: FireTriggersParams<'_>) -> FireReport {
    let FireTriggersParams {
        state,
        identity,
        tenant_id,
        collection,
        triggers,
        bindings,
        cascade_depth,
        cross_shard_origin,
        on_error,
        joined,
    } = params;

    let mut report = FireReport::default();
    for trigger in triggers {
        if let Some(ref when_cond) = trigger.when_condition {
            let crs = crate::control::crs_context::crs_context_for(state);
            match super::evaluate_when_condition(when_cond, bindings, &crs) {
                Ok(true) => {}
                Ok(false) => continue,
                Err(e) => {
                    report.outcomes.push(TriggerOutcome {
                        trigger_name: trigger.name.clone(),
                        error: Some(crate::Error::from(e)),
                    });
                    if on_error == FireErrorPolicy::Abort {
                        break;
                    }
                    continue;
                }
            }
        }

        let block = match state.block_cache.get_or_parse(&trigger.body_sql) {
            Ok(b) => b,
            Err(e) => {
                warn!(
                    trigger = %trigger.name,
                    error = %e,
                    "failed to parse trigger body, skipping"
                );
                continue;
            }
        };

        // Resolve effective identity based on security mode.
        let effective_identity = resolve_trigger_identity(trigger, identity, tenant_id);

        // Audit log the trigger invocation with effective identity.
        info!(
            trigger = %trigger.name,
            collection = collection,
            timing = trigger.timing.as_str(),
            security = trigger.security.as_str(),
            caller = %identity.username,
            effective_user = %effective_identity.username,
            cascade_depth = cascade_depth,
            "trigger invoked"
        );

        let mut executor = StatementExecutor::with_source_in_database(
            state,
            effective_identity,
            tenant_id,
            trigger.database_id,
            cascade_depth + 1,
            crate::event::EventSource::Trigger,
        )
        .with_atomic_body(AtomicBody::trigger(&trigger.name));
        if let Some(ref origin) = cross_shard_origin {
            executor = executor.with_cross_shard_origin(origin.clone());
        }
        if let Some(ctx) = joined {
            executor = executor.joined_into(ctx);
        }

        // A body an earlier firing of this event committed does not run again.
        if let Some(skipped) = super::fire_skip::skipped(&executor, trigger, collection) {
            let failed = skipped.error.is_some();
            report.outcomes.push(skipped);
            if failed && on_error == FireErrorPolicy::Abort {
                break;
            }
            continue;
        }

        let error = executor
            .execute_block(&block, bindings)
            .await
            .err()
            .map(|e| {
                preserve_or_wrap_trigger_error(
                    |err| {
                        format!(
                            "trigger '{}' on '{}' failed: {}",
                            trigger.name, collection, err
                        )
                    },
                    e,
                )
            });
        let failed = error.is_some();
        report.outcomes.push(TriggerOutcome {
            trigger_name: trigger.name.clone(),
            error,
        });
        if failed && on_error == FireErrorPolicy::Abort {
            break;
        }
    }

    report
}

pub(super) fn preserve_or_wrap_trigger_error(
    detail: impl FnOnce(&crate::Error) -> String,
    err: crate::Error,
) -> crate::Error {
    match &err {
        crate::Error::RejectedAuthz { .. } => err,
        crate::Error::Ddl(ddl) if ddl.sqlstate == "42501" => err,
        _ => crate::Error::BadRequest {
            detail: detail(&err),
        },
    }
}

/// Resolve the effective identity for a trigger execution.
///
/// - INVOKER (default): uses the caller's identity (passthrough).
/// - DEFINER: creates a synthetic identity from the trigger's owner.
///   The tenant is always the trigger's tenant — DEFINER cannot cross tenants.
pub(crate) fn resolve_trigger_identity(
    trigger: &StoredTrigger,
    caller: &AuthenticatedIdentity,
    tenant_id: TenantId,
) -> AuthenticatedIdentity {
    match trigger.security {
        TriggerSecurity::Invoker => caller.clone(),
        TriggerSecurity::Definer => {
            // Create a synthetic identity for the trigger owner.
            // The owner is a superuser within the trigger's tenant scope.
            AuthenticatedIdentity::new_internal_service(
                0,
                trigger.owner.clone(),
                tenant_id,
                vec![Role::TenantAdmin],
                true,
                None,
                crate::control::security::identity::DatabaseSet::All,
            )
        }
    }
}

/// Execute BEFORE triggers that can mutate the NEW row.
///
/// Returns the (possibly modified) NEW fields after all BEFORE triggers have run.
/// If a trigger executes `RAISE EXCEPTION`, the error propagates and the DML is aborted.
///
/// Parameters for [`fire_before_triggers_with_mutation`].
pub struct BeforeTriggersMutationParams<'a> {
    /// Shared server state (trigger registry, block cache).
    pub state: &'a SharedState,
    /// Caller identity (used unless a trigger is SECURITY DEFINER).
    pub identity: &'a AuthenticatedIdentity,
    /// Tenant scope for trigger lookup and execution.
    pub tenant_id: TenantId,
    /// Target collection name.
    pub collection: &'a str,
    /// BEFORE triggers to run, in registration order.
    pub triggers: &'a [StoredTrigger],
    /// Row bindings (OLD/NEW) evaluated against each trigger's WHEN clause.
    pub bindings: &'a RowBindings,
    /// Current cascade depth, for infinite-loop protection.
    pub cascade_depth: u32,
    /// NEW row fields, mutated in place by ASSIGN statements across triggers.
    pub new_fields: Option<HashMap<String, nodedb_types::Value>>,
    /// The triggering statement's transaction, which every body joins.
    pub joined: &'a DmlTxnCtx<'a>,
}

/// BEFORE triggers can modify NEW by executing `SET NEW.field = value` statements.
/// Currently, modification happens via RAISE EXCEPTION (abort) or by allowing the
/// trigger body to run side effects. True NEW mutation (returning modified row) is
/// handled by the caller interpreting ASSIGN statements targeting NEW.* fields.
pub async fn fire_before_triggers_with_mutation(
    params: BeforeTriggersMutationParams<'_>,
) -> crate::Result<Option<HashMap<String, nodedb_types::Value>>> {
    let BeforeTriggersMutationParams {
        state,
        identity,
        tenant_id,
        collection,
        triggers,
        bindings,
        cascade_depth,
        mut new_fields,
        joined,
    } = params;

    for trigger in triggers {
        if let Some(ref when_cond) = trigger.when_condition {
            // Rebuild bindings with current (possibly mutated) NEW fields.
            let current_bindings = if let Some(ref fields) = new_fields {
                rebuild_bindings_with_new(bindings, fields)
            } else {
                bindings.clone()
            };
            let crs = crate::control::crs_context::crs_context_for(state);
            if !super::evaluate_when_condition(when_cond, &current_bindings, &crs)? {
                continue;
            }
        }

        let block = match state.block_cache.get_or_parse(&trigger.body_sql) {
            Ok(b) => b,
            Err(e) => {
                warn!(
                    trigger = %trigger.name,
                    error = %e,
                    "failed to parse BEFORE trigger body, skipping"
                );
                continue;
            }
        };

        // Build bindings with current NEW fields for this trigger.
        let current_bindings = if let Some(ref fields) = new_fields {
            rebuild_bindings_with_new(bindings, fields)
        } else {
            bindings.clone()
        };

        let effective_identity = resolve_trigger_identity(trigger, identity, tenant_id);

        info!(
            trigger = %trigger.name,
            collection = collection,
            timing = "BEFORE",
            security = trigger.security.as_str(),
            caller = %identity.username,
            effective_user = %effective_identity.username,
            cascade_depth = cascade_depth,
            "BEFORE trigger invoked"
        );

        let executor = StatementExecutor::with_source_in_database(
            state,
            effective_identity,
            tenant_id,
            trigger.database_id,
            cascade_depth + 1,
            crate::event::EventSource::Trigger,
        )
        .with_atomic_body(AtomicBody::trigger(&trigger.name))
        .joined_into(joined);

        // RAISE EXCEPTION in the body will propagate as an error, aborting the
        // DML. A joined body's publishes wait for the statement's COMMIT.
        if let Err(e) = executor.execute_block(&block, &current_bindings).await {
            return Err(preserve_or_wrap_trigger_error(
                |err| {
                    format!(
                        "BEFORE trigger '{}' on '{}' aborted DML: {}",
                        trigger.name, collection, err
                    )
                },
                e,
            ));
        }

        // Extract NEW.field mutations from ASSIGN statements (e.g., `NEW.total := NEW.total * 0.9`).
        let mutations = executor.take_new_mutations();
        if !mutations.is_empty()
            && let Some(fields) = new_fields.as_mut()
        {
            for (field, value) in mutations {
                fields.insert(field, value);
            }
        }
    }

    Ok(new_fields)
}

/// Rebuild a RowBindings with updated NEW fields (for BEFORE trigger chaining).
fn rebuild_bindings_with_new(
    original: &RowBindings,
    new_fields: &HashMap<String, nodedb_types::Value>,
) -> RowBindings {
    original.with_new_row(new_fields.clone())
}

/// Constant/standalone condition evaluation for trigger WHEN helpers.
///
/// Routes constants and standalone expressions through
/// [`Edge::TriggerWhen`](nodedb_query::Edge::TriggerWhen); unparseable or
/// unbound conditions fail closed (`false`).
pub fn evaluate_simple_condition(condition: &str) -> bool {
    super::evaluate_when_condition(
        condition,
        &RowBindings::empty(),
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn simple_condition_true() {
        assert!(evaluate_simple_condition("TRUE"));
        assert!(evaluate_simple_condition("1"));
    }

    #[test]
    fn simple_condition_false() {
        assert!(!evaluate_simple_condition("FALSE"));
        assert!(!evaluate_simple_condition("0"));
        assert!(!evaluate_simple_condition("NULL"));
    }

    #[test]
    fn expr_and_unbound_when_follow_3vl() {
        assert!(evaluate_simple_condition("'ord-1' IS NOT NULL"));
        assert!(!evaluate_simple_condition("NEW.total > 100"));
        let row = HashMap::from([("total".into(), nodedb_types::Value::Integer(150))]);
        let bindings = RowBindings::after_insert("orders", row);
        assert!(
            super::super::evaluate_when_condition(
                "NEW.total > 100",
                &bindings,
                &nodedb_crs::CrsContext::builtin_only()
            )
            .unwrap()
        );
    }
}
