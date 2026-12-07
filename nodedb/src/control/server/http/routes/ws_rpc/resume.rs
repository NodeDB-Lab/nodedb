// SPDX-License-Identifier: BUSL-1.1

//! WebSocket connection resume (`method: "auth"`) replay and live forwarding.

use std::str::FromStr;
use std::sync::Arc;

use crate::control::change_stream::stream::catch_up::{
    CATCH_UP_EVENTS, ReplayRequest, replay_blocking,
};
use crate::control::change_stream::{ChangeCursor, CursorStep, LiveSubscriptionSet, ReplayStart};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::neutral::change_read_gate::{
    current_delivery_identity, gate_change_collection,
};
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::format::{error_response, format_resume_notification};
use super::process_message::extract_session_id;

pub(super) struct ResumeContext<'a> {
    pub(super) shared: Arc<SharedState>,
    pub(super) identity: &'a AuthenticatedIdentity,
    pub(super) database_id: DatabaseId,
    pub(super) live_tx: &'a tokio::sync::mpsc::Sender<String>,
}

pub(super) async fn resume_auth(
    context: ResumeContext<'_>,
    id: &serde_json::Value,
    req: &serde_json::Value,
    resume_set: &mut LiveSubscriptionSet,
    already_authenticated: bool,
) -> (String, bool) {
    let ResumeContext {
        shared,
        identity,
        database_id,
        live_tx,
    } = context;
    if already_authenticated {
        return (
            error_response(
                id.clone(),
                "resume auth is permitted only once per connection",
            ),
            false,
        );
    }
    let Some(session_id) = extract_session_id(req) else {
        return (
            error_response(id.clone(), "missing params.session_id"),
            false,
        );
    };
    let params = req.get("params").unwrap_or(&serde_json::Value::Null);
    if params.get("last_lsn").is_some() {
        return (
            error_response(
                id.clone(),
                "last_lsn is no longer supported; use the opaque cursor",
            ),
            false,
        );
    }
    let cursor = match params.get("cursor") {
        None | Some(serde_json::Value::Null) => None,
        Some(value) => match value
            .as_str()
            .and_then(|value| ChangeCursor::from_str(value).ok())
        {
            Some(cursor) => Some(cursor),
            None => {
                return (
                    error_response(id.clone(), "cursor must be a valid opaque change cursor"),
                    false,
                );
            }
        },
    };
    let mut feed_identity = match current_delivery_identity(&shared, identity) {
        Some(current) => current,
        None => {
            return (
                error_response(id.clone(), "permission denied: identity revoked or expired"),
                false,
            );
        }
    };
    let subscription =
        shared
            .change_stream
            .subscribe_in_database(None, Some(identity.tenant_id), database_id);
    let start = cursor
        .map(ReplayStart::Cursor)
        .unwrap_or(ReplayStart::Timestamp(0));
    let request = |start: ReplayStart| ReplayRequest {
        tenant_id: identity.tenant_id,
        database_id,
        collection: None,
        start,
        limit: CATCH_UP_EVENTS,
    };
    let mut page = match replay_blocking(&shared, request(start)).await {
        Ok(Ok(page)) => page,
        Err(error) => return (error_response(id.clone(), &error.to_string()), false),
        Ok(Err(_)) => {
            return (
                error_response(
                    id.clone(),
                    "reset_required: cursor cannot resume this stream",
                ),
                false,
            );
        }
    };
    let mut replayed = 0usize;
    let mut closed = false;
    let cursor = loop {
        for change in &page.events {
            let event = &change.event;
            let Some(current) = current_delivery_identity(&shared, &feed_identity) else {
                return (
                    error_response(id.clone(), "permission denied: identity revoked or expired"),
                    false,
                );
            };
            feed_identity = current;
            if gate_change_collection(
                &shared,
                &feed_identity,
                database_id,
                &event.collection,
                "WS stream resume",
            )
            .await
            .is_ok()
            {
                if live_tx
                    .send(format_resume_notification(event, &change.cursor))
                    .await
                    .is_err()
                {
                    closed = true;
                    break;
                }
                replayed += 1;
            }
        }
        if closed || !page.has_more {
            break page.cursor;
        }
        page = match replay_blocking(&shared, request(ReplayStart::Cursor(page.cursor))).await {
            Ok(Ok(next)) => next,
            Err(error) => return (error_response(id.clone(), &error.to_string()), false),
            Ok(Err(_)) => {
                return (
                    error_response(
                        id.clone(),
                        "reset_required: the stream's next change left this node's feed",
                    ),
                    false,
                );
            }
        };
    };
    let snapshot_cursor = cursor.to_string();
    spawn_resume_forwarder(
        resume_set,
        Arc::clone(&shared),
        feed_identity,
        database_id,
        subscription,
        cursor,
        live_tx.clone(),
    );
    let response = serde_json::json!({
        "id": id,
        "result": {
            "session_id": session_id,
            "replayed": replayed,
            "snapshot_cursor": snapshot_cursor,
        }
    })
    .to_string();
    (response, true)
}

fn spawn_resume_forwarder(
    resume_set: &mut LiveSubscriptionSet,
    shared: Arc<SharedState>,
    mut feed_identity: AuthenticatedIdentity,
    database_id: DatabaseId,
    mut subscription: crate::control::change_stream::Subscription,
    mut cursor: ChangeCursor,
    live_tx: tokio::sync::mpsc::Sender<String>,
) {
    resume_set.spawn_task(async move {
        loop {
            match subscription.recv_sequenced().await {
                Ok(event) => match cursor.accept(&event) {
                    CursorStep::Deliver => {
                        let Some(current) = current_delivery_identity(&shared, &feed_identity)
                        else {
                            let _ = live_tx
                                .send(
                                    serde_json::json!({
                                        "method": "error",
                                        "params": {
                                            "sqlstate": "42501",
                                            "error": "permission denied: resume stream closed — identity revoked or expired",
                                        }
                                    })
                                    .to_string(),
                                )
                                .await;
                            break;
                        };
                        feed_identity = current;
                        if gate_change_collection(
                            &shared,
                            &feed_identity,
                            database_id,
                            &event.collection,
                            "WS stream resume",
                        )
                        .await
                        .is_ok()
                            && live_tx
                                .send(format_resume_notification(&event, &cursor))
                                .await
                                .is_err()
                        {
                            break;
                        }
                    }
                    CursorStep::Skip => {}
                    CursorStep::Reset => {
                        let _ = live_tx
                            .send(
                                serde_json::json!({
                                    "method": "reset_required",
                                    "params": {"reason": "change feed gap"}
                                })
                                .to_string(),
                            )
                            .await;
                        break;
                    }
                },
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    let _ = live_tx
                        .send(
                            serde_json::json!({
                                "method": "reset_required",
                                "params": {"reason": "change stream lagged"}
                            })
                            .to_string(),
                        )
                        .await;
                    break;
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    });
}
