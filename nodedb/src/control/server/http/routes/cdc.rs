// SPDX-License-Identifier: BUSL-1.1

//! Change Data Capture SSE and polling endpoints.

use std::convert::Infallible;
use std::str::FromStr;
use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::response::IntoResponse;
use axum::response::sse::{Event, KeepAlive, Sse};
use futures::stream::Stream;
use serde::Deserialize;

use super::super::admission::{admit, admit_without_rate_limit};
use super::super::auth::{ApiError, AppState, ResolvedIdentity};
use super::super::peer::PeerAddr;
use super::query::{DatabaseQueryParam, resolve_database_id};
use super::result_shape::ddl_error_to_api;
use crate::control::change_stream::stream::catch_up::{
    CATCH_UP_EVENTS, ReplayRequest, replay_blocking,
};
use crate::control::change_stream::{
    ChangeCursor, CursorStep, ReplayError, ReplayStart, SequencedChangeEvent,
};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::sessions::{SessionBindRequest, bind_session, stream_until_ended};
use crate::control::server::shared::ddl::neutral::change_read_gate::{
    current_delivery_identity, gate_change_collection,
};
use crate::control::state::SharedState;
use crate::types::DatabaseId;

#[derive(Deserialize, Default)]
pub struct SseParams {
    pub since_ms: Option<u64>,
    pub tenant_id: Option<u64>,
    pub database: Option<String>,
}

#[derive(Deserialize, Default)]
pub struct PollParams {
    pub since_ms: Option<u64>,
    pub cursor: Option<String>,
    /// Retained as a string solely so it produces the explicit migration error.
    pub since_lsn: Option<String>,
    pub limit: Option<usize>,
    pub tenant_id: Option<u64>,
    pub database: Option<String>,
}

pub async fn sse_stream(
    identity: ResolvedIdentity,
    peer: PeerAddr,
    Path(collection): Path<String>,
    Query(params): Query<SseParams>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    reject_tenant_override(params.tenant_id)?;
    let tenant_id = identity.tenant_id();
    let database_id = resolve_database_id(
        &headers,
        &DatabaseQueryParam {
            database: params.database.clone(),
        },
        &state,
    )?;
    // Blacklist + account status, no rate limit: an SSE stream is admitted
    // once at open and then served for as long as it stays connected, so it
    // is not the per-request traffic the rate limiter's cost table models.
    // Runs before the collection authorization and before any subscription or
    // snapshot is taken.
    admit_without_rate_limit(&state, &identity.0, database_id, peer.as_str())?;
    let collection = crate::control::server::shared::request_collection::request_collection(
        database_id,
        &collection,
    )
    .map_err(ApiError::from)?;
    gate_change_collection(
        &state.shared,
        &identity.0,
        database_id,
        &collection,
        "CDC SSE stream",
    )
    .await
    .map_err(ddl_error_to_api)?;

    let cursor = parse_last_event_id(&headers)?;
    if cursor.is_some() && params.since_ms.is_some() {
        return Err(ApiError::BadRequest(
            "since_ms is allowed only for an initial CDC stream".into(),
        ));
    }
    let start = cursor
        .map(ReplayStart::Cursor)
        .unwrap_or(ReplayStart::Timestamp(params.since_ms.unwrap_or(0)));
    let shared = Arc::clone(&state.shared);
    let mut subscription = shared.change_stream.subscribe_in_database(
        Some(collection.clone()),
        Some(tenant_id),
        database_id,
    );
    // The replay goes page by page, from the journal for a cursor the ring
    // no longer serves, then from the ring, so it holds one page at a time.
    // Each page runs on the blocking pool. Live events the replay already
    // covered are skipped by the running cursor.
    let replayed_collection = collection.clone();
    let request = move |start: ReplayStart| ReplayRequest {
        tenant_id,
        database_id,
        collection: Some(replayed_collection.clone()),
        start,
        limit: CATCH_UP_EVENTS,
    };
    let first = replay_blocking(&shared, request(start))
        .await
        .map_err(ApiError::from)?
        .map_err(reset_error)?;
    let next_request = move |cursor: ChangeCursor| request(ReplayStart::Cursor(cursor));
    let binding = bind_session(
        &shared,
        SessionBindRequest::new(&identity.0, "sse", peer.as_str()).in_database(database_id),
    )
    .map_err(ApiError::from)?;
    let mut feed_identity = identity.0;
    let stream = async_stream::stream! {
        let mut page = first;
        let mut cursor = loop {
            let has_more = page.has_more;
            for replayed in page.events {
                if let Err(reason) =
                    recheck_cdc_delivery(&shared, &mut feed_identity, database_id, &collection)
                        .await
                {
                    yield Ok(Event::default().event("error").data(reason));
                    return;
                }
                yield Ok(format_sse_event(&replayed.event, &replayed.cursor));
            }
            if !has_more {
                break Some(page.cursor);
            }
            match replay_blocking(&shared, next_request(page.cursor)).await {
                Ok(Ok(next)) => page = next,
                Ok(Err(_)) => {
                    yield Ok(Event::default().event("reset_required").data("this node no longer holds every change past the stream position; reconnect with a fresh snapshot"));
                    break None;
                }
                Err(error) => {
                    yield Ok(Event::default().event("error").data(error.to_string()));
                    break None;
                }
            }
        };
        while let Some(held) = cursor.as_mut() {
            match subscription.recv_sequenced().await {
                Ok(event) => match held.accept(&event) {
                    CursorStep::Deliver => {
                        if let Err(reason) = recheck_cdc_delivery(
                            &shared,
                            &mut feed_identity,
                            database_id,
                            &collection,
                        )
                        .await
                        {
                            yield Ok(Event::default().event("error").data(reason));
                            cursor = None;
                        } else {
                            yield Ok(format_sse_event(&event, held));
                        }
                    }
                    CursorStep::Skip => {}
                    CursorStep::Reset => {
                        yield Ok(Event::default().event("reset_required").data("this node's change feed has a gap above the stream position; reconnect with a fresh snapshot"));
                        cursor = None;
                    }
                },
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    yield Ok(Event::default().event("reset_required").data("change stream lagged; reconnect with a fresh snapshot"));
                    cursor = None;
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => cursor = None,
            }
        }
    };
    Ok(Sse::new(stream_until_ended(stream, binding)).keep_alive(KeepAlive::default()))
}

pub async fn poll_changes(
    identity: ResolvedIdentity,
    peer: PeerAddr,
    Path(collection): Path<String>,
    Query(params): Query<PollParams>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    reject_tenant_override(params.tenant_id)?;
    if params.since_lsn.is_some() {
        return Err(ApiError::BadRequest(
            "since_lsn is no longer supported; use the opaque cursor parameter".into(),
        ));
    }
    let tenant_id = identity.tenant_id();
    let database_id = resolve_database_id(
        &headers,
        &DatabaseQueryParam {
            database: params.database.clone(),
        },
        &state,
    )?;
    // Full gate: a poll is a discrete per-request read of the caller's change
    // data, exactly the shape the rate limiter's cost table models.
    let rate_limit_headers = admit(&state, &identity.0, database_id, peer.as_str(), "cdc_poll")?;
    let collection = crate::control::server::shared::request_collection::request_collection(
        database_id,
        &collection,
    )
    .map_err(ApiError::from)?;
    gate_change_collection(
        &state.shared,
        &identity.0,
        database_id,
        &collection,
        "CDC poll",
    )
    .await
    .map_err(ddl_error_to_api)?;

    let cursor = params.cursor.as_deref().map(parse_cursor).transpose()?;
    if cursor.is_some() && params.since_ms.is_some() {
        return Err(ApiError::BadRequest(
            "since_ms is allowed only for an initial CDC poll".into(),
        ));
    }
    let start = cursor
        .map(ReplayStart::Cursor)
        .unwrap_or(ReplayStart::Timestamp(params.since_ms.unwrap_or(0)));
    let limit = params.limit.unwrap_or(100).clamp(1, 10_000);
    let snapshot = replay_blocking(
        &state.shared,
        ReplayRequest {
            tenant_id,
            database_id,
            collection: Some(collection.clone()),
            start,
            limit,
        },
    )
    .await
    .map_err(ApiError::from)?
    .map_err(reset_error)?;
    let changes: Vec<_> = snapshot
        .events
        .iter()
        .map(|replayed| change_json(&replayed.event, &replayed.cursor))
        .collect();
    // The cursor resumes past every held event the poll passed over, even
    // when it returned none.
    let next_cursor = serde_json::json!({"cursor": snapshot.cursor.to_string()});
    Ok((
        rate_limit_headers,
        Json(serde_json::json!({ "changes": changes, "next_cursor": next_cursor, "has_more": snapshot.has_more, "count": snapshot.events.len() })),
    )
        .into_response())
}

async fn recheck_cdc_delivery(
    shared: &Arc<SharedState>,
    identity: &mut AuthenticatedIdentity,
    database_id: DatabaseId,
    collection: &str,
) -> Result<(), String> {
    let current = current_delivery_identity(shared, identity)
        .ok_or_else(|| "CDC stream closed: identity revoked or expired".to_string())?;
    *identity = current;
    gate_change_collection(shared, identity, database_id, collection, "CDC SSE stream")
        .await
        .map(|_| ())
        .map_err(|err| err.message)
}

fn reject_tenant_override(tenant_id: Option<u64>) -> Result<(), ApiError> {
    if tenant_id.is_some() {
        Err(ApiError::Forbidden("tenant_id must not be supplied as a query parameter; tenant is determined from the bearer token".into()))
    } else {
        Ok(())
    }
}

fn parse_cursor(token: &str) -> Result<ChangeCursor, ApiError> {
    ChangeCursor::from_str(token)
        .map_err(|_| ApiError::BadRequest("cursor must be a valid opaque change cursor".into()))
}

fn parse_last_event_id(headers: &HeaderMap) -> Result<Option<ChangeCursor>, ApiError> {
    let Some(value) = headers.get("last-event-id") else {
        return Ok(None);
    };
    let value = value
        .to_str()
        .map_err(|_| ApiError::BadRequest("Last-Event-ID must be an opaque change cursor".into()))?
        .trim();
    if value.is_empty() {
        Ok(None)
    } else {
        parse_cursor(value).map(Some)
    }
}

fn reset_error(_: ReplayError) -> ApiError {
    ApiError::HttpStatus(
        410,
        "reset_required: this node no longer holds every change past the cursor".into(),
    )
}

/// One change, and the cursor that resumes right after it.
fn change_json(event: &SequencedChangeEvent, cursor: &ChangeCursor) -> serde_json::Value {
    serde_json::json!({ "operation": event.operation.as_str(), "document_id": event.document_id.as_str(), "timestamp_ms": event.timestamp_ms, "lsn": event.lsn.as_u64(), "collection": event.collection, "cursor": cursor.to_string() })
}

fn format_sse_event(event: &SequencedChangeEvent, cursor: &ChangeCursor) -> Event {
    Event::default()
        .id(cursor.to_string())
        .event(event.operation.as_str().to_lowercase())
        .data(change_json(event, cursor).to_string())
}
