// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `CREATE ALERT` DDL handler.
//!
//! The rule is replicated catalog state: the handler proposes a
//! `PutAlertRule` entry, and every node writes the row and registers the
//! definition. The `_alert_rules` CRDT-sync delta is edge-to-cloud sync, not
//! cluster replication, so it stays here and fires once per statement.

use nodedb_types::DatabaseId;

use crate::control::catalog_entry::incarnation::RowKey;
use crate::control::catalog_overlay::exists_in_block;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::create_guard::{CreateGuard, ParentCollection};
use crate::control::state::SharedState;
use crate::event::alert::types::{AlertCondition, AlertDef, CompareOp, NotifyTarget};

use super::super::super::result::{DdlError, DdlResult};
use super::super::super::sql_parse::resolve_name_token;
use super::super::auth_support::{require_tenant_admin, status};
use super::super::create_propose::{Created, propose_if_free};

/// CRDT collection name for alert rule sync between Origin and Lite.
const ALERT_RULES_CRDT_COLLECTION: &str =
    crate::event::crdt_sync::types::DefinitionFamily::AlertRules.collection();

fn err(sqlstate: &str, message: String) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// Parsed `CREATE ALERT` request — fields extracted by the nodedb-sql parser.
///
/// `condition_raw` is the raw condition text (e.g. `"AVG(temperature) > 90.0"`).
/// `notify_targets_raw` is the raw NOTIFY section text.
#[derive(Clone, Copy)]
pub struct CreateAlertRequest<'a> {
    pub name: &'a str,
    pub collection: &'a str,
    pub where_filter: Option<&'a str>,
    pub condition_raw: &'a str,
    pub group_by: &'a [String],
    pub window_raw: &'a str,
    pub fire_after: u32,
    pub recover_after: u32,
    pub severity: &'a str,
    pub notify_targets_raw: &'a str,
    /// Session database the alert is created in. Scopes catalog lookups,
    /// the in-memory registry, and background eval-loop dispatch routing.
    pub database_id: DatabaseId,
}

/// Handle `CREATE ALERT`. Converts raw strings to `AlertCondition` and `Vec<NotifyTarget>`.
pub async fn create_alert(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    req: &CreateAlertRequest<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    let CreateAlertRequest {
        name,
        collection,
        where_filter,
        condition_raw,
        group_by,
        window_raw,
        fire_after,
        recover_after,
        severity,
        notify_targets_raw,
        database_id,
    } = *req;
    require_tenant_admin(identity, "create alerts")?;

    let tenant_id = identity.tenant_id.as_u64();

    let parent = ParentCollection::read(state, database_id, tenant_id, collection)?;
    // A soft-dropped collection is no source.
    if state
        .credentials
        .catalog()
        .get_collection(database_id, tenant_id, collection)
        .map_err(|e| DdlError::from_error_in_context("catalog error", &e))?
        .is_none_or(|coll| !coll.is_active)
    {
        return Err(err(
            "42P01",
            format!("collection '{collection}' does not exist"),
        ));
    }

    // The duplicate check runs again under the DDL preparation lock, so two
    // concurrent creates of one alert cannot both commit.
    let duplicate = || err("42710", format!("alert '{name}' already exists"));
    let guard = CreateGuard::new("alert", name, {
        let name = name.to_string();
        move |state| {
            Ok(exists_in_block(
                &RowKey::AlertRule(database_id.as_u64(), tenant_id, &name),
                state
                    .alert_registry
                    .get(database_id.as_u64(), tenant_id, &name)
                    .is_some(),
            ))
        }
    })
    .on_collection(parent);
    if guard.taken(state)? {
        return Err(duplicate());
    }

    // Parse condition from raw string.
    let condition = parse_condition_raw(condition_raw)?;

    // Parse WINDOW duration.
    let window_ms = nodedb_types::kv_parsing::parse_interval_to_ms(window_raw)
        .map_err(|e| err("42601", format!("invalid window duration: {e}")))?
        as u64;

    // Parse NOTIFY targets.
    let notify_targets = parse_notify_targets_raw(notify_targets_raw)?;
    // A webhook URL is user-supplied: it passes the `[egress]` policy here, and
    // again before every send.
    for target in &notify_targets {
        if let NotifyTarget::Webhook { url } = target {
            state.remote_sources.egress().check_url(url).map_err(|e| {
                err(
                    "42501",
                    format!("NOTIFY WEBHOOK fails the [egress] policy: {e}"),
                )
            })?;
        }
    }

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| DdlError::internal("system clock error"))?
        .as_secs();

    let def = AlertDef {
        database_id: database_id.as_u64(),
        tenant_id,
        name: name.to_string(),
        collection: collection.to_string(),
        where_filter: where_filter.map(|s| s.to_string()),
        condition,
        group_by: group_by.to_vec(),
        window_ms,
        fire_after,
        recover_after,
        severity: severity.to_string(),
        notify_targets,
        enabled: true,
        owner: identity.username.clone(),
        created_at: now,
    };

    // Replicate the row and the registry install to every node.
    let entry = crate::control::catalog_entry::CatalogEntry::PutAlertRule(Box::new(def.clone()));
    if propose_if_free(state, entry, guard).await? == Created::Taken {
        return Err(duplicate());
    }

    // Definition notice for the tenant admins' Lite sessions. Handler-scoped:
    // the apply path runs on every node, so emitting there duplicates it.
    super::super::system_notice::SystemNotice {
        state,
        database_id,
        tenant_id,
        collection: ALERT_RULES_CRDT_COLLECTION,
        document_id: def.name.clone(),
    }
    .upsert(&def);

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("CREATE ALERT {name}"),
    );

    tracing::info!(name, collection, "alert rule created");

    Ok(status("CREATE ALERT"))
}

/// The aggregates a grouped timeseries scan computes, the only source an
/// alert condition reads.
const ALERT_AGGREGATES: &[&str] = &[
    "count",
    "sum",
    "avg",
    "min",
    "max",
    "first",
    "last",
    "ts_stddev",
];

/// Parse `agg_func(column) op threshold` from raw condition string.
fn parse_condition_raw(raw: &str) -> Result<AlertCondition, DdlError> {
    let s = raw.trim();
    let open = s.find('(').ok_or_else(|| {
        err(
            "42601",
            "expected agg_func(column) in CONDITION".to_string(),
        )
    })?;
    let close = s
        .find(')')
        .ok_or_else(|| err("42601", "missing ')' in CONDITION".to_string()))?;

    let agg_func = s
        .get(..open)
        .ok_or_else(|| {
            err(
                "42601",
                "expected agg_func(column) in CONDITION".to_string(),
            )
        })?
        .trim()
        .to_lowercase();
    if !ALERT_AGGREGATES.contains(&agg_func.as_str()) {
        return Err(err(
            "42883",
            format!(
                "alert aggregate '{agg_func}' is not supported; expected one of: {}",
                ALERT_AGGREGATES.join(", ")
            ),
        ));
    }
    let inner = s.get(open + 1..close).ok_or_else(|| {
        err(
            "42601",
            "expected agg_func(column) in CONDITION".to_string(),
        )
    })?;
    let column = resolve_name_token(inner.trim());
    let remainder = s
        .get(close + 1..)
        .ok_or_else(|| {
            err(
                "42601",
                "expected comparison operator in CONDITION".to_string(),
            )
        })?
        .trim();

    let (op_str, rest) = if remainder.starts_with(">=")
        || remainder.starts_with("<=")
        || remainder.starts_with("!=")
        || remainder.starts_with("<>")
    {
        (&remainder[..2], remainder[2..].trim())
    } else if remainder.starts_with('>') || remainder.starts_with('<') || remainder.starts_with('=')
    {
        (&remainder[..1], remainder[1..].trim())
    } else {
        return Err(err(
            "42601",
            format!("expected comparison operator in CONDITION: {remainder}"),
        ));
    };

    let op = CompareOp::parse(op_str)
        .ok_or_else(|| err("42601", format!("unknown operator: {op_str}")))?;

    let threshold: f64 = rest
        .parse()
        .map_err(|_| err("42601", format!("expected numeric threshold: {rest}")))?;

    Ok(AlertCondition {
        agg_func,
        column,
        op,
        threshold,
    })
}

/// Parse NOTIFY targets from raw NOTIFY section text.
fn parse_notify_targets_raw(raw: &str) -> Result<Vec<NotifyTarget>, DdlError> {
    if raw.is_empty() {
        return Ok(Vec::new());
    }
    let mut targets = Vec::new();
    for part in split_top_level_commas(raw) {
        let part = part.trim().trim_end_matches(';').trim();
        if part.is_empty() {
            continue;
        }
        if part
            .get(..6)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("TOPIC "))
        {
            let name = extract_inner_quoted(part, 6)?;
            targets.push(NotifyTarget::Topic { name });
        } else if part
            .get(..8)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("WEBHOOK "))
        {
            let url = extract_inner_quoted(part, 8)?;
            targets.push(NotifyTarget::Webhook { url });
        } else if part
            .get(..12)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("INSERT INTO "))
        {
            let after_insert = part
                .get(12..)
                .ok_or_else(|| DdlError::new("42601", "expected INSERT INTO target"))?;
            let (table, columns) = parse_insert_target(after_insert)?;
            targets.push(NotifyTarget::InsertInto { table, columns });
        }
    }
    Ok(targets)
}

fn split_top_level_commas(s: &str) -> Vec<&str> {
    let mut results = Vec::new();
    let mut depth = 0usize;
    let mut start = 0;
    for (i, ch) in s.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => {
                results.push(&s[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    if start < s.len() {
        results.push(&s[start..]);
    }
    results
}

fn extract_inner_quoted(s: &str, offset: usize) -> Result<String, DdlError> {
    let after = s[offset..].trim_start();
    let start = after
        .find('\'')
        .ok_or_else(|| err("42601", "expected quoted value".to_string()))?;
    let end = after[start + 1..]
        .find('\'')
        .ok_or_else(|| err("42601", "missing closing quote".to_string()))?;
    Ok(after[start + 1..start + 1 + end].to_string())
}

fn parse_insert_target(s: &str) -> Result<(String, Vec<String>), DdlError> {
    let s = s.trim();
    if let Some(paren_start) = s.find('(') {
        let table = resolve_name_token(s.get(..paren_start).unwrap_or_default().trim());
        let paren_end = s
            .rfind(')')
            .ok_or_else(|| err("42601", "missing ')' in INSERT INTO target".to_string()))?;
        let inner = s.get(paren_start + 1..paren_end).ok_or_else(|| {
            err(
                "42601",
                "malformed column list in INSERT INTO target".to_string(),
            )
        })?;
        if !s.get(paren_end + 1..).unwrap_or_default().trim().is_empty() {
            return Err(err(
                "42601",
                "unexpected text after INSERT INTO column list".to_string(),
            ));
        }
        let cols: Vec<String> = inner
            .split(',')
            .map(|c| c.trim())
            .filter(|c| !c.is_empty())
            .map(resolve_name_token)
            .collect();
        if table.is_empty() || cols.len() != 7 {
            return Err(err(
                "42601",
                "alert INSERT INTO target requires a table and exactly seven columns".to_string(),
            ));
        }
        Ok((table, cols))
    } else {
        let table = resolve_name_token(s.split_whitespace().next().unwrap_or(s));
        if table.is_empty() {
            return Err(err(
                "42601",
                "alert INSERT INTO target requires a table".to_string(),
            ));
        }
        Ok((table, Vec::new()))
    }
}

#[cfg(test)]
#[path = "create_tests.rs"]
mod tests;
