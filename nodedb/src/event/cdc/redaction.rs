// SPDX-License-Identifier: BUSL-1.1

//! Column redaction for the CDC events a change-stream subscriber receives.
//!
//! A [`CdcEvent`] carries the written row itself: `new_value`, the UPDATE
//! pre-image `old_value`, and the per-field diffs computed from the two. None
//! of those reach the named-projection shaping core where a query's rows are
//! redacted, so a subscriber would otherwise read stored columns that every
//! other delivery surface masks. The rules are applied here instead, through
//! the same shared hook, so the mask / hash / null semantics stay defined
//! exactly once.
//!
//! The router decodes the stored row bytes ONCE per `WriteEvent`
//! (`CdcRouter::route_event`), so by the time an event is deliverable these
//! payloads are already decoded `serde_json::Value` maps of stored fields — the
//! flat row map the SELECT path redacts, not the stored MessagePack bytes the
//! device-sync surfaces hand over.
//!
//! The scope a policy is keyed on belongs to the subscriber, never to the
//! event:
//!
//! - Control-Plane readers — the stream SELECT and the HTTP poll / SSE
//!   endpoints — are the authenticated caller, whose roles are resolved per
//!   request.
//! - Event-Plane deliveries — the webhook POST and Kafka publish tasks — have
//!   no request to resolve anything from. Their scope is the one an
//!   authenticated principal's `CREATE CHANGE STREAM` captured onto the
//!   subscription record itself
//!   (`ChangeStreamDef::subscriber_roles`), which the delivery task reads back
//!   from the stream registry. No identity is pulled across the Data→Event bus.
//!
//! A captured scope that carries no roles proves nothing about the destination.
//! Every policy is keyed on a role, so no policy can match it. Events of a
//! collection some policy protects are then withheld instead of delivered in the
//! clear. The check runs per collection, so a stream over unprotected
//! collections keeps delivering.
//!
//! Rules are keyed per collection and a wildcard stream carries events from
//! many, so the resolved inputs are rebuilt only when consecutive events cross
//! a collection boundary.

use std::sync::Arc;

use crate::control::security::redaction::RedactionStore;
use crate::control::server::response_shape::redaction::QueryRedaction;
use crate::control::state::SharedState;
use crate::event::cdc::event::CdcEvent;
use crate::event::cdc::redaction_warn;
use crate::event::field_diff::FieldDiff;
use crate::types::{DatabaseId, TenantId};

/// Where a subscriber's roles came from, which decides what an empty role list
/// means.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ScopeOrigin {
    /// Resolved per request from the authenticated caller. No roles then means
    /// the caller genuinely holds none — the same identity the SELECT path
    /// serves unmasked, and the same one the planner's refusal pass lets
    /// through.
    LiveIdentity,
    /// Captured onto the subscription record at `CREATE CHANGE STREAM`. The
    /// destination is not the creator. No roles then proves nothing about what
    /// the destination is entitled to read.
    CapturedSubscription,
}

/// The subscriber-scoped redaction inputs for one delivery surface.
pub struct CdcSubscriberScope {
    tenant_id: TenantId,
    roles: Vec<String>,
    origin: ScopeOrigin,
    /// The last collection resolved, with its inputs. The collection name is
    /// empty until the first event resolves one, and no collection is named
    /// with the empty string, so the first event always rebuilds.
    resolved: (String, QueryRedaction),
}

impl CdcSubscriberScope {
    /// Build the inputs for an authenticated caller holding `roles` in
    /// `tenant_id`.
    pub fn new(tenant_id: TenantId, roles: Vec<String>) -> Self {
        Self::with_origin(tenant_id, roles, ScopeOrigin::LiveIdentity)
    }

    fn with_origin(tenant_id: TenantId, roles: Vec<String>, origin: ScopeOrigin) -> Self {
        let redaction = QueryRedaction::new(tenant_id, roles.clone(), Vec::new());
        Self {
            tenant_id,
            roles,
            origin,
            resolved: (String::new(), redaction),
        }
    }

    /// The scope a change stream's Event-Plane deliveries run under.
    ///
    /// Resolved from the subscription record itself — the roles the Control
    /// Plane captured onto it when an authenticated principal created the
    /// stream. No identity is resolved here, and nothing is read back across
    /// the Data→Event bus.
    ///
    /// `None` when the stream has no registered definition: there is then no
    /// subscriber to evaluate a policy for, and the caller must deliver
    /// nothing.
    pub fn for_stream(
        state: &SharedState,
        database_id: DatabaseId,
        tenant_id: u64,
        stream_name: &str,
    ) -> Option<Self> {
        let def = state
            .stream_registry
            .get(database_id, tenant_id, stream_name)?;
        Some(Self::for_def(&def))
    }

    /// Build the captured Event-Plane subscriber scope directly from `def`.
    pub fn for_def(def: &crate::event::cdc::stream_def::ChangeStreamDef) -> Self {
        Self::with_origin(
            TenantId::new(def.tenant_id),
            def.subscriber_roles.clone(),
            ScopeOrigin::CapturedSubscription,
        )
    }

    /// The event this subscriber may receive, or `None` when it must be
    /// dropped.
    ///
    /// The returned handle is the SAME event when no rule covers its
    /// collection — the buffered payload is shared by every consumer of the
    /// stream, so a delivery under no policy neither clones nor rewrites it and
    /// the frame stays byte-identical. When a rule does apply, the rewrite
    /// happens on a private copy, leaving the buffered original intact for the
    /// next subscriber, whose rules may differ.
    ///
    /// `None` means the payload would have reached the subscriber in the clear
    /// under a policy that covers it — either because a rule covers the
    /// collection and the payload could not be reached, or because the
    /// subscription carries nothing to evaluate that policy against.
    pub fn apply(
        &mut self,
        store: &RedactionStore,
        event: &Arc<CdcEvent>,
    ) -> Option<Arc<CdcEvent>> {
        // A CDC event names its collection bare. Policies are stored under the
        // database-qualified name, so the lookup qualifies it.
        let qualified =
            nodedb_types::QualifiedCollection::new(event.database_id, &event.collection);
        if self.entitlement_is_unprovable(store, qualified.as_str()) {
            warn_unprovable_entitlement(event);
            return None;
        }

        let redaction = self.resolved_for(qualified.as_str());
        if !redaction.has_any_rule(store) {
            return Some(Arc::clone(event));
        }

        let mut redacted = CdcEvent::clone(event);
        if !redact_row_value(redaction, store, &mut redacted.new_value)
            || !redact_row_value(redaction, store, &mut redacted.old_value)
        {
            warn_dropped(event);
            return None;
        }
        redact_field_diffs(redaction, store, redacted.field_diffs.as_mut());
        Some(Arc::new(redacted))
    }

    /// Rewrite a consumed batch in place, keeping only what may be delivered.
    ///
    /// Events [`CdcSubscriberScope::apply`] refuses are dropped from the batch
    /// rather than delivered in the clear. The batch's per-partition offsets
    /// were computed from the events as consumed, so a dropped event still
    /// advances the cursor past itself and is not redelivered forever.
    pub fn retain_deliverable(&mut self, store: &RedactionStore, events: &mut Vec<Arc<CdcEvent>>) {
        let mut deliverable = Vec::with_capacity(events.len());
        for event in events.iter() {
            if let Some(event) = self.apply(store, event) {
                deliverable.push(event);
            }
        }
        *events = deliverable;
    }

    /// Whether this event's collection is protected but the subscriber cannot
    /// be shown to be entitled to any part of it.
    ///
    /// A subscription whose creator held no roles captures an empty list. No
    /// policy is keyed on the empty list, so every rule on the collection would
    /// fail to match. The stored columns would then go out in the clear, to a
    /// webhook endpoint or a Kafka topic that no later request can take them
    /// back from.
    ///
    /// The question is asked per collection. An unprotected collection has
    /// nothing to prove entitlement to, so its stream keeps delivering.
    fn entitlement_is_unprovable(&self, store: &RedactionStore, collection: &str) -> bool {
        self.origin == ScopeOrigin::CapturedSubscription
            && self.roles.is_empty()
            && store.has_any_rule_for_collection_any_role(self.tenant_id.as_u64(), collection)
    }

    /// The redaction inputs for `collection`, rebuilt only when it changed.
    fn resolved_for(&mut self, collection: &str) -> &QueryRedaction {
        if self.resolved.0 != collection {
            self.resolved = (
                collection.to_string(),
                QueryRedaction::new(
                    self.tenant_id,
                    self.roles.clone(),
                    vec![(String::new(), collection.to_string())],
                ),
            );
        }
        &self.resolved.1
    }
}

/// Log a payload a rule covers but that cannot be rewritten.
///
/// Rate limited per `(tenant, collection)`: the shape of a payload is a
/// property of how the rows are written, so an event that hits this raises it
/// again for every sibling row.
fn warn_dropped(event: &CdcEvent) {
    if !redaction_warn::should_warn(
        event.tenant_id,
        &event.collection,
        redaction_warn::WithheldReason::UnreadablePayload,
    ) {
        return;
    }
    tracing::warn!(
        collection = %event.collection,
        row_id = %event.row_id,
        offset = %event.offset_token(),
        "CDC events dropped: a redaction rule covers this collection but the \
         event payload is not a stored row map"
    );
}

/// Log a subscription that cannot be shown to be entitled to a protected
/// collection, naming the operator action that clears it.
///
/// Rate limited per `(tenant, collection)`: the condition belongs to the
/// subscription record, so it holds for every event the stream carries until an
/// operator acts on it.
fn warn_unprovable_entitlement(event: &CdcEvent) {
    if !redaction_warn::should_warn(
        event.tenant_id,
        &event.collection,
        redaction_warn::WithheldReason::UnprovableEntitlement,
    ) {
        return;
    }
    tracing::warn!(
        collection = %event.collection,
        row_id = %event.row_id,
        offset = %event.offset_token(),
        "CDC events dropped: a redaction policy protects this collection but the \
         change stream captured no subscriber roles, so the destination cannot be \
         shown to be entitled to the stored values — recreate the change stream as \
         a principal holding the roles the destination should receive under, to \
         resume delivery"
    );
}

/// Redact one row payload in place, reporting whether it may be delivered.
///
/// A payload a rule covers must be a map of stored fields for the rules, which
/// name columns, to reach anything. Anything else cannot be redacted at all, so
/// it is refused rather than delivered.
///
/// The matching itself goes through [`RedactionStore::apply_flat_row`], the one
/// definition every delivery surface shares. It is reached directly rather than
/// through the `redact_envelope_row` hook because this payload is a stored row
/// map, never a scan envelope: a two-column row whose columns happened to be
/// named `id` and `data` would be mistaken for one, and its own `id` / `data`
/// rules silently skipped.
fn redact_row_value(
    redaction: &QueryRedaction,
    store: &RedactionStore,
    value: &mut Option<serde_json::Value>,
) -> bool {
    match value {
        // A payload the operation does not carry — an INSERT has no pre-image
        // — holds nothing to redact.
        None => true,
        Some(serde_json::Value::Object(fields)) => {
            let ctx = redaction.ctx(store);
            ctx.store
                .apply_flat_row(ctx.tenant_id, ctx.roles, ctx.collections, fields);
            true
        }
        Some(_) => false,
    }
}

/// Redact the per-field diffs of an UPDATE in place.
///
/// A diff restates a changed column's before and after values beside its
/// dot-path, so a diff on a ruled column carries exactly what the rule removed
/// from `old_value` and `new_value`. Each side is rewritten under the column
/// the path is rooted at, which is the name a rule can be written against; the
/// diff list itself — its length, paths and ops — is left intact so the wire
/// shape does not change.
fn redact_field_diffs(
    redaction: &QueryRedaction,
    store: &RedactionStore,
    diffs: Option<&mut Vec<FieldDiff>>,
) {
    let Some(diffs) = diffs else {
        return;
    };
    for diff in diffs {
        let root = diff_root_field(&diff.field).to_string();
        if !redaction.field_has_rule(store, &root) {
            continue;
        }
        redact_diff_side(redaction, store, &root, &mut diff.old_value);
        redact_diff_side(redaction, store, &root, &mut diff.new_value);
    }
}

/// The stored column a diff path is rooted at: `blocks[3].content` → `blocks`.
fn diff_root_field(path: &str) -> &str {
    let end = path.find(['.', '[']).unwrap_or(path.len());
    &path[..end]
}

/// Rewrite one side of a diff as if it were that column's value in a row.
fn redact_diff_side(
    redaction: &QueryRedaction,
    store: &RedactionStore,
    root: &str,
    side: &mut Option<serde_json::Value>,
) {
    let Some(value) = side.take() else {
        return;
    };
    let mut row = serde_json::Map::with_capacity(1);
    row.insert(root.to_string(), value);
    let ctx = redaction.ctx(store);
    ctx.store
        .apply_flat_row(ctx.tenant_id, ctx.roles, ctx.collections, &mut row);
    // A rule rewrites the column's value and never removes the key, so the
    // side is restored; a missing key would mean nothing is left to deliver.
    *side = row.get_mut(root).map(serde_json::Value::take);
}

#[cfg(test)]
#[path = "redaction_tests.rs"]
mod tests;
