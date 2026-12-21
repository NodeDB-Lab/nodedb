// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `LIVE SELECT * FROM <collection>` subscription setup.
//!
//! Validates syntax through `nodedb_sql::parse_live_select`, enforces
//! [`super::change_read_gate::gate_change_collection`] before registering a
//! change-stream subscriber, and preserves quoted collection case across both
//! pgwire and WebSocket RPC transports.

use crate::bridge::scan_filter::ScanFilter;
use crate::control::change_stream::{ChangeEvent, Subscription};
use crate::control::security::auth_context::AuthContext;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::rls::RlsPolicyStore;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::result::DdlError;
use super::change_read_gate;

/// Opened change-stream subscription for a `LIVE SELECT` statement.
pub struct LiveSelectSubscription {
    pub subscription: Subscription,
    pub subscription_id: u64,
    pub channel: String,
    pub collection: String,
}

/// Parse `sql`, authorize `identity` on the target collection in `database_id`,
/// and register a live change-stream subscription.
pub async fn subscribe_live_select(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<LiveSelectSubscription, DdlError> {
    let spec = nodedb_sql::parse_live_select(sql)
        .map_err(|error| DdlError::from_sql_error(error, identity.tenant_id))?;

    change_read_gate::gate_change_collection(
        state,
        identity,
        database_id,
        &spec.collection,
        "LIVE SELECT",
    )
    .await?;

    let subscription = state.change_stream.subscribe_in_database(
        Some(spec.collection.clone()),
        Some(identity.tenant_id),
        database_id,
    );
    let subscription_id = subscription.id;
    let channel = format!("live_{}", spec.collection);

    Ok(LiveSelectSubscription {
        subscription,
        subscription_id,
        channel,
        collection: spec.collection,
    })
}

/// Parse `sql`, authorize `identity` on the target collection allowing RLS read
/// policies (permission trees and redacted PKs remain refused with `0A000`),
/// and register a live change-stream subscription. Callers MUST filter every
/// emitted frame through [`live_event_passes_rls`].
pub async fn subscribe_live_select_with_rls_filter(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<LiveSelectSubscription, DdlError> {
    let spec = nodedb_sql::parse_live_select(sql)
        .map_err(|error| DdlError::from_sql_error(error, identity.tenant_id))?;

    change_read_gate::gate_change_collection_allowing_rls(
        state,
        identity,
        database_id,
        &spec.collection,
        "LIVE SELECT",
    )
    .await?;

    let subscription = state.change_stream.subscribe_in_database(
        Some(spec.collection.clone()),
        Some(identity.tenant_id),
        database_id,
    );
    let subscription_id = subscription.id;
    let channel = format!("live_{}", spec.collection);

    Ok(LiveSelectSubscription {
        subscription,
        subscription_id,
        channel,
        collection: spec.collection,
    })
}

/// Evaluate a collection's combined RLS read policy in-memory against a single
/// change event. Fail-closed: returns `false` if policy compilation fails, an
/// `$auth.*` reference is unresolved, `document_id == "*"`, `event.after` is
/// `None`, or the filter fails to deserialize or evaluate to `true`.
pub fn live_event_passes_rls(
    rls: &RlsPolicyStore,
    auth: &AuthContext,
    collection: &str,
    event: &ChangeEvent,
    crs: &nodedb_crs::CrsContext<'_>,
) -> bool {
    let compiled =
        match rls.combined_read_predicate_with_auth(auth.tenant_id.as_u64(), collection, auth) {
            Ok(Some(bytes)) => bytes,
            Ok(None) | Err(_) => return false,
        };
    if compiled.is_empty() {
        return true;
    }
    if event.document_id.as_str() == "*" {
        return false;
    }
    let Some(after) = event.after.as_ref() else {
        return false;
    };
    let filters: Vec<ScanFilter> = match zerompk::from_msgpack(&compiled) {
        Ok(f) => f,
        Err(_) => return false,
    };
    let Ok(doc_mp) = nodedb_types::json_to_msgpack(after) else {
        return false;
    };
    matches!(
        ScanFilter::all_match_binary(&filters, &doc_mp, crs),
        Ok(true)
    )
}

#[cfg(test)]
#[path = "live_select_tests.rs"]
mod tests;
