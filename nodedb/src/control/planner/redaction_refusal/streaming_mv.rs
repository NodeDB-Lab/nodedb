// SPDX-License-Identifier: BUSL-1.1

//! Refusal of streaming materialized views that would persist a redacted value.
//!
//! A streaming MV is maintained in the Event Plane from the CDC events of its
//! source stream: the group-by key is built from the stored columns of
//! `new_value`, and each aggregate reads one of them. Both outlive the event —
//! the key IS the MV's row identity and the aggregate its accumulated state — so
//! grouping by, or aggregating, a redacted column writes the protected value
//! into the view's own storage. Reading the view back through the redacting
//! SELECT path does not undo that: the cleartext is already at rest, keyed by or
//! summarised from exactly what the policy exists to withhold.
//!
//! This is the definition-time twin of the aggregate refusal beside it, which
//! refuses `MIN(<redacted>)` for the same reason one level earlier — a value
//! that has already been read cannot be masked afterwards.
//!
//! Unlike the query-path refusals, the question here is role-agnostic. A view is
//! defined once and read by every identity thereafter, so a rule held by ANY
//! role is enough: there is no requester to key the decision on at the moment
//! the storage decision is made. `RefusalCtx` answers the role-scoped question
//! and cannot express this one; both reach the same matching primitive on
//! [`RedactionStore`], so the mask/no-mask decision still has a single
//! definition.
//!
//! ORDERING: this closes the case where the policy exists first. A policy
//! created AFTER a view has already been maintained cannot un-persist what the
//! view stored — the refusal is a gate on new definitions, not a retroactive
//! erase — so an existing view keeps aggregating the now-protected column until
//! it is dropped and recreated.

use crate::control::security::redaction::RedactionStore;
use crate::event::streaming_mv::types::AggDef;

/// Refuse a streaming MV definition whose state would hold redacted values.
///
/// `source_collection` is the collection the source change stream watches, or
/// `None` when the stream is a wildcard: rows then arrive from every collection
/// in the tenant, so the column is matched tenant-wide rather than passing
/// unchecked.
///
/// Returns `Err(crate::Error::RejectedAuthz)`, the refusal every redaction
/// check raises, which clients see as `42501`.
pub fn refuse_redacted_streaming_mv(
    store: &RedactionStore,
    tenant_id: u64,
    source_collection: Option<&str>,
    group_by_columns: &[String],
    aggregates: &[AggDef],
) -> crate::Result<()> {
    // A group-by column is matched as written. The processor resolves a handful
    // of names (`event_type`, `collection`, `row_id`, …) from the event envelope
    // instead of from `new_value`, but a collection that also has a stored column
    // of that name and a rule on it is refused rather than reasoned about: the
    // safe direction for a name that is ambiguous between an envelope field and
    // a protected column is not to persist it.
    for column in group_by_columns {
        if store.has_rule_for_field_any_role(tenant_id, source_collection, column) {
            return Err(refusal(tenant_id, source_collection, column, "grouping by"));
        }
    }

    // `AggDef::source_field` is the same resolution the processor extracts the
    // aggregate input with, so the column refused here is the column that would
    // have been read. `COUNT(*)` reads none and is never refused. `COUNT(col)`
    // reads the column to skip NULL, so it is refused as the query path does.
    for aggregate in aggregates {
        let Some(column) = aggregate.source_field() else {
            continue;
        };
        if store.has_rule_for_field_any_role(tenant_id, source_collection, column) {
            return Err(refusal(tenant_id, source_collection, column, "aggregating"));
        }
    }

    Ok(())
}

/// Refuse a streaming MV `WHERE` clause whose predicate evaluates a redacted
/// column on every incoming event.
pub fn refuse_redacted_streaming_mv_filters(
    store: &RedactionStore,
    tenant_id: u64,
    source_collection: Option<&str>,
    filter_columns: &[String],
) -> crate::Result<()> {
    for column in filter_columns {
        if store.has_rule_for_field_any_role(tenant_id, source_collection, column) {
            return Err(refusal(
                tenant_id,
                source_collection,
                column,
                "filtering on",
            ));
        }
    }
    Ok(())
}

fn refusal(tenant_id: u64, collection: Option<&str>, column: &str, action: &str) -> crate::Error {
    let scope = match collection {
        Some(name) => format!("on '{name}'"),
        None => "on a collection of this tenant (the source stream is a wildcard)".to_string(),
    };
    super::lookup::redaction_refusal(
        tenant_id,
        format!(
            "column '{column}' {scope} is redacted: {action} it in a streaming materialized view \
             is not permitted — the view persists what it derives from each event, so the \
             protected value would be stored in the clear in the view's own state"
        ),
    )
}

#[cfg(test)]
#[path = "streaming_mv_tests.rs"]
mod tests;
