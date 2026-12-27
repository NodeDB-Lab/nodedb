// SPDX-License-Identifier: BUSL-1.1

//! What a Lite session hears about a function, a procedure or a trigger.
//!
//! The catalog's post-apply step sends these messages, so a session hears of a
//! definition once it is committed, from the node it is connected to. A
//! definition that rolls back sends nothing.

use nodedb_types::sync::wire::DefinitionSyncMsg;
use tracing::warn;

use crate::control::security::catalog::procedure_types::StoredProcedure;
use crate::control::security::catalog::trigger_types::StoredTrigger;
use crate::control::security::catalog::{FunctionLanguage, StoredFunction};
use crate::control::state::SharedState;
use crate::types::DatabaseId;

/// The kind of a definition, as Lite names it.
#[derive(Debug, Clone, Copy)]
pub(crate) enum DefinitionKind {
    Function,
    Procedure,
    Trigger,
}

impl DefinitionKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Function => "function",
            Self::Procedure => "procedure",
            Self::Trigger => "trigger",
        }
    }
}

/// Tell the connected Lite sessions what function `stored` leaves them with.
///
/// Lite evaluates SQL bodies only. A WASM function has none, so its message
/// removes the SQL function it replaced.
pub(crate) fn send_function(shared: &SharedState, stored: &StoredFunction) {
    if stored.language == FunctionLanguage::Wasm {
        return send_delete(
            shared,
            DefinitionKind::Function,
            stored.database_id,
            stored.tenant_id,
            &stored.name,
        );
    }
    let parameters: Vec<serde_json::Value> = stored
        .parameters
        .iter()
        .map(|p| serde_json::json!({ "name": p.name, "data_type": p.data_type }))
        .collect();
    let body = serde_json::json!({
        "name": stored.name,
        "parameters": parameters,
        "return_type": stored.return_type,
        "body_sql": stored.body_sql,
        "owner": stored.owner,
        "created_at": stored.created_at,
    });
    send_put(
        shared,
        DefinitionKind::Function,
        stored.database_id,
        stored.tenant_id,
        &stored.name,
        &body,
    );
}

/// Send procedure `stored` to the connected Lite sessions.
pub(crate) fn send_procedure(shared: &SharedState, stored: &StoredProcedure) {
    let parameters: Vec<serde_json::Value> = stored
        .parameters
        .iter()
        .map(|p| {
            serde_json::json!({
                "name": p.name,
                "data_type": p.data_type,
                "direction": p.direction.as_str(),
            })
        })
        .collect();
    let body = serde_json::json!({
        "name": stored.name,
        "parameters": parameters,
        "body_sql": stored.body_sql,
        "max_iterations": stored.max_iterations,
        "timeout_secs": stored.timeout_secs,
        "owner": stored.owner,
        "created_at": stored.created_at,
    });
    send_put(
        shared,
        DefinitionKind::Procedure,
        stored.database_id,
        stored.tenant_id,
        &stored.name,
        &body,
    );
}

/// Send trigger `stored` to the connected Lite sessions.
pub(crate) fn send_trigger(shared: &SharedState, stored: &StoredTrigger) {
    let events: Vec<&str> = [
        (stored.events.on_insert, "INSERT"),
        (stored.events.on_update, "UPDATE"),
        (stored.events.on_delete, "DELETE"),
    ]
    .into_iter()
    .filter_map(|(on, name)| on.then_some(name))
    .collect();
    let body = serde_json::json!({
        "name": stored.name,
        "collection": stored.collection,
        "timing": stored.timing.as_str(),
        "events": events,
        "granularity": stored.granularity.as_str(),
        "when_condition": stored.when_condition,
        "body_sql": stored.body_sql,
        "priority": stored.priority,
        "enabled": stored.enabled,
        "execution_mode": stored.execution_mode.as_str(),
        "owner": stored.owner,
        "created_at": stored.created_at,
    });
    send_put(
        shared,
        DefinitionKind::Trigger,
        stored.database_id,
        stored.tenant_id,
        &stored.name,
        &body,
    );
}

/// Tell the connected Lite sessions that `name` is gone.
pub(crate) fn send_delete(
    shared: &SharedState,
    kind: DefinitionKind,
    database_id: DatabaseId,
    tenant_id: u64,
    name: &str,
) {
    shared.definition_sync_fanout.broadcast(&DefinitionSyncMsg {
        tenant_id,
        database_id: database_id.as_u64(),
        definition_type: kind.as_str().into(),
        name: name.into(),
        action: "delete".into(),
        payload: Vec::new(),
    });
}

fn send_put(
    shared: &SharedState,
    kind: DefinitionKind,
    database_id: DatabaseId,
    tenant_id: u64,
    name: &str,
    body: &serde_json::Value,
) {
    let payload = match sonic_rs::to_vec(body) {
        Ok(payload) => payload,
        Err(error) => {
            warn!(
                kind = kind.as_str(),
                name,
                %error,
                "definition_sync: the definition does not serialize; Lite sessions keep the old one"
            );
            return;
        }
    };
    shared.definition_sync_fanout.broadcast(&DefinitionSyncMsg {
        tenant_id,
        database_id: database_id.as_u64(),
        definition_type: kind.as_str().into(),
        name: name.into(),
        action: "put".into(),
        payload,
    });
}
