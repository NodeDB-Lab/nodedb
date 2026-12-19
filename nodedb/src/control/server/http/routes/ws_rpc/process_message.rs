// SPDX-License-Identifier: BUSL-1.1

//! Single WebSocket message processing for the JSON-RPC protocol.

use std::sync::Arc;

use crate::control::change_stream::{CursorStep, LiveSubscriptionSet, Subscription};
use crate::control::security::auth_context::AuthContext;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::jwks::registry::VerifiedJwtClaims;
use crate::control::security::sessions::KillReason;
use crate::control::server::session_auth::check_verified_jwt_active;
use crate::control::server::shared::ddl::neutral::change_read_gate::{
    current_delivery_identity, gate_change_collection_allowing_rls,
};
use crate::control::server::shared::ddl::neutral::live_select::{
    live_event_passes_rls, subscribe_live_select_with_rls_filter,
};
use crate::control::server::shared::session::read_consistency::parse_request_field;
use crate::control::server::shared::session::read_scope::with_request_consistency;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, ReadConsistency, TraceId};

use super::execute_sql::{WsSqlError, execute_sql_rpc};
use super::format::{
    error_response, format_sequenced_live_notification, ws_error_from_gateway, ws_runner_error,
};
use super::resume::{ResumeContext, resume_auth};

pub fn extract_session_id(req: &serde_json::Value) -> Option<String> {
    req.get("params")
        .and_then(|params| params.get("session_id"))
        .and_then(|id| id.as_str())
        .filter(|id| !id.is_empty())
        .map(String::from)
}

/// The level `params.read_consistency` names, `Strong` when the request names
/// none. A value that is not a known level's string is refused.
fn request_consistency(req: &serde_json::Value) -> crate::Result<ReadConsistency> {
    let Some(field) = req
        .get("params")
        .and_then(|params| params.get("read_consistency"))
    else {
        return parse_request_field(None);
    };
    match field.as_str() {
        Some(level) => parse_request_field(Some(level)),
        None => parse_request_field(Some(field.to_string().as_str())),
    }
}

pub(super) struct MessageContext<'a> {
    pub(super) shared: Arc<SharedState>,
    pub(super) query_ctx: &'a crate::control::planner::context::QueryContext,
    pub(super) identity: &'a AuthenticatedIdentity,
    pub(super) database_id: DatabaseId,
    pub(super) trace_id: TraceId,
    pub(super) live_tx: &'a tokio::sync::mpsc::Sender<String>,
    /// Real client socket address (`ip:port`), extracted from `PeerAddr` at upgrade time.
    pub(super) peer_addr: &'a str,
    pub(super) verified_jwt: Option<&'a VerifiedJwtClaims>,
    pub(super) session_id: &'a str,
}

/// Returns whether the connection has completed its one permitted resume auth.
pub(super) async fn process_message(
    context: MessageContext<'_>,
    text: &str,
    live_set: &mut LiveSubscriptionSet,
    resume_set: &mut LiveSubscriptionSet,
    resume_authenticated: bool,
) -> (String, bool) {
    let MessageContext {
        shared,
        query_ctx,
        identity,
        database_id,
        trace_id,
        live_tx,
        peer_addr,
        verified_jwt,
        session_id,
    } = context;
    let req: serde_json::Value = match crate::util::bounded_json::from_str(text) {
        Ok(value) => value,
        Err(error) => {
            return (
                error_response(serde_json::Value::Null, &format!("invalid JSON: {error}")),
                false,
            );
        }
    };
    let id = req.get("id").cloned().unwrap_or(serde_json::Value::Null);
    let method = req
        .get("method")
        .and_then(|value| value.as_str())
        .unwrap_or("unknown");
    match method {
        "ping" => (
            serde_json::json!({"id": id, "result": "pong"}).to_string(),
            false,
        ),
        "auth" => {
            if let Err(error) = admit_ws_message(
                &shared,
                identity,
                database_id,
                peer_addr,
                verified_jwt,
                session_id,
                "stream_poll",
            ) {
                return (ws_error_from_gateway(&id, &error), false);
            }
            resume_auth(
                ResumeContext {
                    shared,
                    identity,
                    database_id,
                    live_tx,
                },
                &id,
                &req,
                resume_set,
                resume_authenticated,
            )
            .await
        }
        "query" => {
            let sql = req
                .get("params")
                .and_then(|params| params.get("sql"))
                .and_then(|sql| sql.as_str())
                .unwrap_or("");
            if sql.is_empty() {
                return (error_response(id, "missing params.sql"), false);
            }
            let consistency = match request_consistency(&req) {
                Ok(consistency) => consistency,
                Err(error) => return (ws_error_from_gateway(&id, &error), false),
            };
            let response = match with_request_consistency(
                consistency,
                execute_sql_rpc(
                    &shared,
                    query_ctx,
                    identity,
                    database_id,
                    sql,
                    trace_id,
                    peer_addr,
                    verified_jwt,
                    session_id,
                ),
            )
            .await
            {
                Ok(result) => serde_json::json!({"id": id, "result": result}).to_string(),
                Err(WsSqlError::Engine(error)) => {
                    shared.database_metrics.record_error(database_id);
                    ws_error_from_gateway(&id, &error)
                }
                Err(WsSqlError::Runner(error)) => {
                    shared.database_metrics.record_error(database_id);
                    ws_runner_error(&id, &error, identity.tenant_id)
                }
            };
            (response, false)
        }
        "live" => {
            if let Err(error) = admit_ws_message(
                &shared,
                identity,
                database_id,
                peer_addr,
                verified_jwt,
                session_id,
                "stream_poll",
            ) {
                return (ws_error_from_gateway(&id, &error), false);
            }
            let sql = req
                .get("params")
                .and_then(|params| params.get("sql"))
                .and_then(|sql| sql.as_str())
                .unwrap_or("");
            let live_sub =
                match subscribe_live_select_with_rls_filter(&shared, identity, database_id, sql)
                    .await
                {
                    Ok(sub) => sub,
                    Err(err) => {
                        return (
                            error_response(
                                id,
                                &format!("{} (SQLSTATE {})", err.message, err.sqlstate),
                            ),
                            false,
                        );
                    }
                };
            let sub_id = live_sub.subscription_id;
            let collection = live_sub.collection;
            spawn_live_forwarder(
                live_set,
                Arc::clone(&shared),
                identity.clone(),
                database_id,
                collection.clone(),
                live_sub.subscription,
                live_tx.clone(),
                verified_jwt.cloned(),
                session_id.to_owned(),
            );
            (
                serde_json::json!({
                    "id": id,
                    "result": {
                        "subscription_id": sub_id,
                        "collection": collection,
                        "status": "active",
                    }
                })
                .to_string(),
                false,
            )
        }
        _ => (
            error_response(id, &format!("unknown method: {method}")),
            false,
        ),
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_live_forwarder(
    live_set: &mut LiveSubscriptionSet,
    shared: Arc<SharedState>,
    mut identity: AuthenticatedIdentity,
    database_id: DatabaseId,
    collection: String,
    mut sub: Subscription,
    live_tx: tokio::sync::mpsc::Sender<String>,
    verified_jwt: Option<VerifiedJwtClaims>,
    session_id: String,
) {
    let sub_id = sub.id;
    // The subscription receives exactly the events past its start.
    let mut cursor = sub.start_cursor().clone();
    live_set.spawn_task(async move {
        loop {
            match sub.recv_sequenced().await {
                Ok(event) => match cursor.accept(&event) {
                    CursorStep::Deliver => {
                        if let Some(verified) = verified_jwt.as_ref()
                            && let Err(err) = check_verified_jwt_active(&shared, verified)
                        {
                            let reason = if matches!(err, crate::Error::SessionTokenRevoked) {
                                KillReason::TokenRevoked
                            } else {
                                KillReason::TokenExpired
                            };
                            shared
                                .session_registry
                                .kill_session_by_id(&session_id, reason);
                            let _ = live_tx
                                .send(
                                    serde_json::json!({
                                        "method": "error",
                                        "params": {
                                            "subscription_id": sub_id,
                                            "sqlstate": "28000",
                                            "error": err.to_string(),
                                        }
                                    })
                                    .to_string(),
                                )
                                .await;
                            break;
                        }
                        if let Err((sqlstate, msg)) =
                            recheck_ws_collection(&shared, &mut identity, database_id, &collection)
                                .await
                        {
                            let _ = live_tx
                                .send(
                                    serde_json::json!({
                                        "method": "error",
                                        "params": {
                                            "subscription_id": sub_id,
                                            "sqlstate": sqlstate,
                                            "error": msg,
                                        }
                                    })
                                    .to_string(),
                                )
                                .await;
                            break;
                        }
                        let mut auth = match verified_jwt.as_ref() {
                            Some(verified) => AuthContext::from_verified_jwt(
                                verified,
                                &identity,
                                session_id.clone(),
                            ),
                            None => AuthContext::from_identity(&identity, session_id.clone()),
                        };
                        auth.database_id = Some(database_id);
                        let crs = crate::control::crs_context::catalog_crs_context(
                            shared.credentials.catalog(),
                        );
                        if !live_event_passes_rls(
                            &shared.rls,
                            &auth,
                            &collection,
                            event.event(),
                            &crs,
                        ) {
                            continue;
                        }
                        if live_tx
                            .send(format_sequenced_live_notification(sub_id, &event, &cursor))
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
                                    "params": {"subscription_id": sub_id, "reason": "change feed gap"}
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
                                "params": {"subscription_id": sub_id, "reason": "change stream lagged"}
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

fn admit_ws_message(
    shared: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    peer_addr: &str,
    verified_jwt: Option<&VerifiedJwtClaims>,
    session_id: &str,
    operation: &str,
) -> crate::Result<()> {
    let mut request_builder = crate::control::security::request_scope::RequestAuthScope::builder(
        identity,
        shared.auth_stores(),
    )
    .with_session_database(Some(database_id))
    .with_optional_verified_jwt(verified_jwt);
    if !session_id.is_empty() {
        request_builder = request_builder.with_session_id(session_id);
    }
    let request = request_builder.build_for_client(peer_addr)?;
    crate::control::server::session_auth::check_request_admission(shared, &request, operation)?;
    Ok(())
}

async fn recheck_ws_collection(
    shared: &SharedState,
    identity: &mut AuthenticatedIdentity,
    database_id: DatabaseId,
    collection: &str,
) -> Result<(), (String, String)> {
    let current = current_delivery_identity(shared, identity).ok_or_else(|| {
        (
            "42501".to_string(),
            "permission denied: live subscription terminated — identity revoked or expired"
                .to_string(),
        )
    })?;
    *identity = current;
    gate_change_collection_allowing_rls(shared, identity, database_id, collection, "LIVE SELECT")
        .await
        .map(|_| ())
        .map_err(|err| (err.sqlstate, err.message))
}
