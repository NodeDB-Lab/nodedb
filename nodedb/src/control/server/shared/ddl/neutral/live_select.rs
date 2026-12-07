// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `LIVE SELECT * FROM <collection>` subscription setup.
//!
//! Validates syntax through `nodedb_sql::parse_live_select`, enforces
//! [`super::change_read_gate::gate_change_collection`] before registering a
//! change-stream subscriber, and preserves quoted collection case across both
//! pgwire and WebSocket RPC transports.

use crate::control::change_stream::Subscription;
use crate::control::security::identity::AuthenticatedIdentity;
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
