// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `CREATE TRIGGER` DDL handler.
//!
//! The catalog path (`propose_and_apply`, the `emit_trigger_put`
//! definition-sync broadcast, and the `audit_record` call) runs here. The
//! result is the protocol-neutral [`DdlResult`] / [`DdlError`].

use crate::control::security::catalog::trigger_types::{
    TriggerEvents, TriggerExecutionMode, TriggerGranularity, TriggerSecurity, TriggerTiming,
};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::create_guard::{CreateGuard, ParentCollection};
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{require_tenant_admin, status};
use super::super::create_propose::{Created, propose_if_free};
use super::engine_support::check_trigger_target;

/// Parsed `CREATE TRIGGER` request — fields extracted by the nodedb-sql parser.
#[derive(Clone, Copy)]
pub struct CreateTriggerRequest<'a> {
    pub or_replace: bool,
    pub execution_mode: &'a str,
    pub name: &'a str,
    pub timing: &'a str,
    pub events_insert: bool,
    pub events_update: bool,
    pub events_delete: bool,
    pub collection: &'a str,
    pub granularity: &'a str,
    pub when_condition: Option<&'a str>,
    pub priority: i32,
    pub security: Option<&'a str>,
    pub body_sql: &'a str,
}

/// Handle `CREATE [OR REPLACE] TRIGGER ...` from typed AST fields.
pub async fn create_trigger(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: crate::types::DatabaseId,
    req: CreateTriggerRequest<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    let CreateTriggerRequest {
        or_replace,
        execution_mode,
        name,
        timing,
        events_insert,
        events_update,
        events_delete,
        collection,
        granularity,
        when_condition,
        priority,
        security,
        body_sql,
    } = req;
    require_tenant_admin(identity, "create triggers")?;

    let tenant_id = identity.tenant_id.as_u64();

    // The check runs again under the DDL preparation lock, so two concurrent
    // creates of one trigger cannot both commit. A catalog-read fault stops
    // the create: it must not pass as "no trigger".
    let duplicate = || DdlError::new("42710", format!("trigger '{name}' already exists"));
    let parent = ParentCollection::read(state, database_id, tenant_id, collection)?;
    let guard = CreateGuard::new("trigger", name, {
        let name = name.to_string();
        move |state| {
            // OR REPLACE takes the name whoever holds it.
            if or_replace {
                return Ok(false);
            }
            Ok(state
                .credentials
                .catalog()
                .get_trigger_in_database(database_id, tenant_id, &name)
                .map_err(|e| DdlError::from_error(&e))?
                .is_some())
        }
    })
    .on_collection(parent);
    if guard.taken(state)? {
        return Err(duplicate());
    }

    // Validate the trigger body parses as procedural SQL, including inner DML.
    let block = crate::control::planner::procedural::parse_block(body_sql)
        .map_err(|e| DdlError::new("42601", format!("trigger body parse error: {e}")))?;
    super::super::body_dml_validate::validate_block_dml(&block, "trigger", |sql| {
        std::borrow::Cow::Owned(replace_row_refs(sql))
    })?;

    if let Some(cond) = when_condition {
        crate::control::trigger::parse_when_condition(cond)
            .map_err(|e| DdlError::new("42601", format!("trigger WHEN clause parse error: {e}")))?;
    }

    let execution_mode_enum = parse_execution_mode(execution_mode);
    let timing_enum = parse_timing(timing);
    let granularity_enum = parse_granularity(granularity);
    if granularity_enum == TriggerGranularity::Statement && timing_enum != TriggerTiming::After {
        return Err(DdlError::new(
            "0A000",
            format!(
                "trigger '{name}': {} ... FOR EACH STATEMENT is not supported; \
                 use AFTER ... FOR EACH STATEMENT or FOR EACH ROW",
                timing_enum.as_str()
            ),
        ));
    }
    let security_enum = parse_security(security)?;
    check_trigger_target(
        state.credentials.catalog(),
        database_id,
        identity.tenant_id,
        name,
        collection,
        timing_enum,
        execution_mode_enum,
    )?;

    if execution_mode_enum == TriggerExecutionMode::Sync {
        tracing::info!(
            trigger = %name,
            collection = %collection,
            "SYNC trigger created — trigger body DML must target same vShard"
        );
    }
    if execution_mode_enum == TriggerExecutionMode::Async {
        tracing::debug!(
            trigger = %name,
            collection = %collection,
            "ASYNC trigger: side effects are eventually consistent"
        );
    }

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| DdlError::internal("system clock before UNIX epoch"))?
        .as_secs();

    let batch_mode = crate::control::trigger::batch::classify::classify_trigger_body(body_sql);

    let events = TriggerEvents {
        on_insert: events_insert,
        on_update: events_update,
        on_delete: events_delete,
    };

    let stored = crate::control::security::catalog::trigger_types::StoredTrigger {
        tenant_id,
        database_id,
        name: name.to_string(),
        collection: collection.to_string(),
        timing: timing_enum,
        events,
        granularity: granularity_enum,
        when_condition: when_condition.map(|s| s.to_string()),
        body_sql: body_sql.to_string(),
        priority,
        enabled: true,
        execution_mode: execution_mode_enum,
        security: security_enum,
        batch_mode,
        owner: identity.username.clone(),
        created_at: now,
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    };

    let entry = crate::control::catalog_entry::CatalogEntry::PutTrigger(Box::new(stored.clone()));
    if propose_if_free(state, entry, guard).await? == Created::Taken {
        return Err(duplicate());
    }

    // Broadcast to connected Lite sessions after the catalog commit is durable.
    emit_trigger_put(state, &stored);

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!(
            "CREATE TRIGGER {} {} {} ON {}",
            stored.name,
            stored.timing.as_str(),
            stored.events.display(),
            stored.collection
        ),
    );

    Ok(status("CREATE TRIGGER"))
}

/// Substitute `NEW.<field>` and `OLD.<field>` outside string literals with a
/// placeholder literal so inner trigger SQL can be syntax-validated at CREATE.
fn replace_row_refs(sql: &str) -> String {
    let chars: Vec<char> = sql.chars().collect();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0;
    let mut in_single = false;
    while i < chars.len() {
        let ch = chars[i];
        if in_single {
            out.push(ch);
            if ch == '\'' {
                if chars.get(i + 1) == Some(&'\'') {
                    out.push('\'');
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }
        if ch == '\'' {
            in_single = true;
            out.push(ch);
            i += 1;
            continue;
        }
        let is_boundary = i == 0 || !(chars[i - 1].is_ascii_alphanumeric() || chars[i - 1] == '_');
        if is_boundary
            && i + 4 < chars.len()
            && chars[i + 3] == '.'
            && ((chars[i].eq_ignore_ascii_case(&'N')
                && chars[i + 1].eq_ignore_ascii_case(&'E')
                && chars[i + 2].eq_ignore_ascii_case(&'W'))
                || (chars[i].eq_ignore_ascii_case(&'O')
                    && chars[i + 1].eq_ignore_ascii_case(&'L')
                    && chars[i + 2].eq_ignore_ascii_case(&'D')))
        {
            let mut j = i + 4;
            while j < chars.len() && (chars[j].is_ascii_alphanumeric() || chars[j] == '_') {
                j += 1;
            }
            if j > i + 4 {
                out.push_str("'__trigger_ref__'");
                i = j;
                continue;
            }
        }
        out.push(ch);
        i += 1;
    }
    out
}

/// Encode the stored trigger and broadcast a `DefinitionSyncMsg` to all
/// connected Lite sessions after the catalog commit is durable.
pub(super) fn emit_trigger_put(
    state: &crate::control::state::SharedState,
    stored: &crate::control::security::catalog::trigger_types::StoredTrigger,
) {
    use nodedb_types::sync::wire::DefinitionSyncMsg;

    let mut events: Vec<&str> = Vec::new();
    if stored.events.on_insert {
        events.push("INSERT");
    }
    if stored.events.on_update {
        events.push("UPDATE");
    }
    if stored.events.on_delete {
        events.push("DELETE");
    }

    let payload_json = serde_json::json!({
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

    match sonic_rs::to_vec(&payload_json) {
        Ok(payload) => {
            let msg = DefinitionSyncMsg {
                tenant_id: stored.tenant_id,
                database_id: stored.database_id.as_u64(),
                definition_type: "trigger".into(),
                name: stored.name.clone(),
                action: "put".into(),
                payload,
            };
            state.definition_sync_fanout.broadcast(&msg);
        }
        Err(e) => {
            tracing::warn!(
                name = %stored.name,
                error = %e,
                "definition_sync: failed to serialize trigger payload; skipping broadcast"
            );
        }
    }
}

fn parse_execution_mode(s: &str) -> TriggerExecutionMode {
    match s.to_uppercase().as_str() {
        "SYNC" => TriggerExecutionMode::Sync,
        "DEFERRED" => TriggerExecutionMode::Deferred,
        _ => TriggerExecutionMode::Async,
    }
}

fn parse_timing(s: &str) -> TriggerTiming {
    match s.to_uppercase().as_str() {
        "BEFORE" => TriggerTiming::Before,
        "INSTEAD OF" => TriggerTiming::InsteadOf,
        _ => TriggerTiming::After,
    }
}

fn parse_granularity(s: &str) -> TriggerGranularity {
    if s.to_uppercase() == "STATEMENT" {
        TriggerGranularity::Statement
    } else {
        TriggerGranularity::Row
    }
}

/// Resolve the `SECURITY` clause, rejecting a mode the execution model cannot
/// honour.
///
/// Trigger bodies run asynchronously on the Event Plane, driven by a
/// `WriteEvent` that carries a tenant but no user identity — the invoking
/// session is long gone by the time the body fires. `SECURITY INVOKER` is
/// therefore not implementable here, and silently storing it while executing as
/// definer will leave the catalog describing a guarantee that does not exist.
/// An unspecified clause resolves to `DEFINER`, which is what actually happens.
fn parse_security(s: Option<&str>) -> Result<TriggerSecurity, DdlError> {
    let Some(mode) = s else {
        return Ok(TriggerSecurity::Definer);
    };
    match mode.to_uppercase().as_str() {
        "DEFINER" => Ok(TriggerSecurity::Definer),
        "INVOKER" => Err(DdlError::new(
            "0A000",
            "SECURITY INVOKER is not supported for triggers: bodies execute \
                      asynchronously from a write event that carries no invoking identity. \
                      Use SECURITY DEFINER (the default).",
        )),
        other => Err(DdlError::new(
            "42601",
            format!("unrecognised trigger SECURITY mode '{other}'"),
        )),
    }
}
