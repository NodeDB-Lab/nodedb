// SPDX-License-Identifier: BUSL-1.1

//! SSE streaming endpoint for change stream consumption.
//!
//! `GET /v1/streams/{stream}/events?group={group}&partition=3`
//!
//! Pushes events as Server-Sent Events in real-time. On each poll cycle,
//! reads new events from the buffer since the consumer group's committed
//! offset. The consumer must COMMIT OFFSET via SQL to advance the cursor.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::response::sse::{Event, KeepAlive, Sse};
use futures::stream::Stream;
use serde::Deserialize;
use sonic_rs;

use super::super::admission::admit_without_rate_limit;
use super::super::auth::{ApiError, AppState, ResolvedIdentity};
use super::super::peer::PeerAddr;
use super::query::{DatabaseQueryParam, resolve_database_id};
use super::result_shape::ddl_error_to_api;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::sessions::{SessionBindRequest, bind_session, stream_until_ended};
use crate::control::server::shared::ddl::neutral::change_read_gate::{
    current_delivery_identity, gate_change_collection, gate_change_stream_target,
};
use crate::control::state::SharedState;
use crate::event::cdc::CdcSubscriberScope;
use crate::event::cdc::consume::{ConsumeError, ConsumeParams, consume_stream};
use crate::types::DatabaseId;

/// Query parameters.
#[derive(Deserialize, Default)]
pub struct SseParams {
    /// Consumer group name (required).
    pub group: Option<String>,
    /// Optional: stream from a specific partition only.
    pub partition: Option<u32>,
    /// Detected and rejected — callers must not supply `tenant_id` as a
    /// query parameter. Tenant is always sourced from the bearer token.
    pub tenant_id: Option<u64>,
    /// Optional database selector. The header takes precedence when present.
    pub database: Option<String>,
}

/// Drop guard that deregisters a consumer from partition assignment
/// on ALL exit paths (normal close, error, panic, task cancellation).
struct ConsumerGuard {
    shared: Arc<SharedState>,
    database_id: DatabaseId,
    tenant_id: u64,
    stream_name: String,
    group: String,
    consumer_id: String,
}

impl Drop for ConsumerGuard {
    fn drop(&mut self) {
        self.shared.consumer_assignments.leave(
            self.database_id,
            self.tenant_id,
            &self.stream_name,
            &self.group,
            &self.consumer_id,
        );
    }
}

/// `GET /v1/streams/{stream}/events`
pub async fn stream_events(
    identity: ResolvedIdentity,
    peer: PeerAddr,
    Path(stream_name): Path<String>,
    Query(params): Query<SseParams>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    // Reject any attempt to override the caller's tenant via query string.
    if params.tenant_id.is_some() {
        return Err(ApiError::Forbidden(
            "tenant_id must not be supplied as a query parameter; \
             tenant is determined from the bearer token"
                .into(),
        ));
    }

    let group = params.group.unwrap_or_default().to_lowercase();
    let tenant_id = identity.tenant_id().as_u64();
    let database_id = resolve_database_id(
        &headers,
        &DatabaseQueryParam {
            database: params.database.clone(),
        },
        &state,
    )?;
    let stream_name = stream_name.to_lowercase();
    let partition = params.partition;

    // Blacklist + account status, no rate limit: an SSE stream is admitted
    // once at open and then served for as long as it stays connected, so it
    // is not the per-request traffic the rate limiter's cost table models. It
    // runs before authorization and before any consumer-group assignment is
    // claimed.
    admit_without_rate_limit(&state, &identity.0, database_id, peer.as_str())?;

    // Gate database access, Read permission, RLS, permission tree, and PK
    // redaction before opening the SSE response or claiming a consumer slot.
    let _ = gate_change_stream_target(
        &state.shared,
        &identity.0,
        database_id,
        &stream_name,
        "change stream SSE",
    )
    .await
    .map_err(ddl_error_to_api)?;

    let subscriber_tenant = identity.tenant_id();
    let binding = bind_session(
        &state.shared,
        SessionBindRequest::new(&identity.0, "sse", peer.as_str()).in_database(database_id),
    )
    .map_err(ApiError::from)?;
    let mut feed_identity = identity.0;

    let stream = async_stream::stream! {
        if group.is_empty() {
            yield Ok(Event::default()
                .event("error")
                .data("missing 'group' query parameter"));
            return;
        }

        // Generate a unique consumer ID using process ID + atomic counter.
        let consumer_id = unique_consumer_id();

        // Register consumer and create a Drop guard for guaranteed cleanup.
        state.shared.consumer_assignments.join(
            database_id,
            tenant_id,
            &stream_name,
            &group,
            &consumer_id,
        );
        let _guard = ConsumerGuard {
            shared: Arc::clone(&state.shared),
            database_id,
            tenant_id,
            stream_name: stream_name.clone(),
            group: group.clone(),
            consumer_id,
        };

        loop {
            let subscriber_roles = match recheck_stream_poll(
                &state.shared,
                &mut feed_identity,
                database_id,
                &stream_name,
            )
            .await
            {
                Ok(roles) => roles,
                Err(reason) => {
                    yield Ok(Event::default().event("error").data(reason));
                    return;
                }
            };

            let consume_params = ConsumeParams {
                database_id,
                tenant_id,
                stream_name: &stream_name,
                group_name: &group,
                partition,
                limit: 100,
            };

            let mut result = match consume_stream(&state.shared, &consume_params).await {
                Ok(r) => r,
                Err(ConsumeError::RemotePartition { leader_node, .. }) => {
                    match crate::event::cdc::consume::consume_remote(
                        &state.shared,
                        &consume_params,
                        leader_node,
                    )
                    .await
                    {
                        Ok(r) => r,
                        Err(e @ ConsumeError::OffsetOutOfRange { .. }) => {
                            yield Ok(Event::default()
                                .event("reset_required")
                                .data(e.to_string()));
                            return;
                        }
                        Err(e) => {
                            yield Ok(Event::default()
                                .event("error")
                                .data(e.to_string()));
                            return;
                        }
                    }
                }
                Err(e @ ConsumeError::OffsetOutOfRange { .. }) => {
                    yield Ok(Event::default()
                        .event("reset_required")
                        .data(e.to_string()));
                    return;
                }
                Err(ConsumeError::BufferEmpty(_)) => {
                    // No events yet — wait and retry.
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
                Err(e) => {
                    yield Ok(Event::default()
                        .event("error")
                        .data(e.to_string()));
                    return; // _guard dropped here → leave() called.
                }
            };
            let mut subscriber =
                CdcSubscriberScope::new(subscriber_tenant, subscriber_roles);
            subscriber.retain_deliverable(&state.shared.redaction, &mut result.events);
            if !result.events.is_empty() {
                for event in &result.events {
                    if let Err(reason) = recheck_stream_event_delivery(
                        &state.shared,
                        &mut feed_identity,
                        database_id,
                        &stream_name,
                        &event.collection,
                    )
                    .await
                    {
                        yield Ok(Event::default().event("error").data(reason));
                        return;
                    }
                    let json = sonic_rs::to_string(event).unwrap_or_default();
                    yield Ok(Event::default()
                        .event("change")
                        .id(event.offset_token())
                        .data(json));
                }
            }

            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // _guard dropped here on any exit → leave() called.
    };

    Ok(Sse::new(stream_until_ended(stream, binding)).keep_alive(KeepAlive::default()))
}

async fn recheck_stream_poll(
    shared: &Arc<SharedState>,
    identity: &mut AuthenticatedIdentity,
    database_id: DatabaseId,
    stream_name: &str,
) -> Result<Vec<String>, String> {
    let current = current_delivery_identity(shared, identity)
        .ok_or_else(|| "change stream closed: identity revoked or expired".to_string())?;
    *identity = current;
    gate_change_stream_target(
        shared,
        identity,
        database_id,
        stream_name,
        "change stream SSE",
    )
    .await
    .map_err(|err| err.message)
}

async fn recheck_stream_event_delivery(
    shared: &Arc<SharedState>,
    identity: &mut AuthenticatedIdentity,
    database_id: DatabaseId,
    stream_name: &str,
    event_collection: &str,
) -> Result<(), String> {
    recheck_stream_poll(shared, identity, database_id, stream_name).await?;
    if !stream_name.starts_with("topic:") {
        gate_change_collection(
            shared,
            identity,
            database_id,
            event_collection,
            "change stream SSE",
        )
        .await
        .map(|_| ())
        .map_err(|err| err.message)?;
    }
    Ok(())
}

/// Generate a unique consumer ID using process ID + monotonic counter.
fn unique_consumer_id() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("sse-{}-{seq}", std::process::id())
}
