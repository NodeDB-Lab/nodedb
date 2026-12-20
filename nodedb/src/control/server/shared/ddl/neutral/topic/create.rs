// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `CREATE TOPIC` DDL handler.
//!
//! The definition is replicated: the row and the `EpTopicRegistry` install
//! both land on every node, so a topic created here is publishable cluster
//! wide. The registry is the duplicate authority, and it is rebuilt from the
//! catalog at boot.
//!
//! Syntax: `CREATE TOPIC <name> [WITH (RETENTION = '1 hour')]`

use crate::control::catalog_entry::incarnation::RowKey;
use crate::control::catalog_overlay::exists_in_block;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::sql_parse::parse_ident_token;
use crate::control::server::shared::session::create_guard::CreateGuard;
use crate::control::state::SharedState;
use crate::event::cdc::stream_def::RetentionConfig;
use crate::event::topic::{TopicDef, validate_topic_name};
use crate::types::DatabaseId;
use nodedb_sql::parser::preprocess::lex::{find_ascii_case_insensitive, find_ascii_keyword};

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{require_tenant_admin, status, strip_if_not_exists};
use super::super::create_propose::{Created, propose_if_free};

pub async fn create_topic(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    parts: &[&str],
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "create topics")?;

    // parts: ["CREATE", "TOPIC", ["IF", "NOT", "EXISTS",] "<name>", ...]
    let (if_not_exists, remaining) = strip_if_not_exists(parts, 2);
    if remaining.len() < 3 {
        return Err(DdlError::new(
            "42601",
            "expected CREATE TOPIC [IF NOT EXISTS] <name>",
        ));
    }

    let name = parse_ident_token(remaining[2])?;
    validate_topic_name(&name).map_err(|message| DdlError::new("42601", message.to_string()))?;
    let tenant_id = identity.tenant_id.as_u64();
    let lifecycle_lock = state
        .ep_topic_registry
        .lifecycle_lock(database_id, tenant_id, &name);
    let _guard = lifecycle_lock.lock().await;

    // Parse optional retention from WITH clause.
    let mut retention = RetentionConfig {
        max_events: 10_000,
        max_age_secs: 3_600, // 1 hour default for topics.
    };

    if let Some(with_pos) = find_ascii_keyword(sql, "WITH") {
        let with_section = sql[with_pos + 4..].trim();
        if let Some(inner) = with_section
            .strip_prefix('(')
            .and_then(|s| s.split_once(')'))
            .map(|(inner, _)| inner)
            && let Some(ret_pos) = find_ascii_case_insensitive(inner, "RETENTION")
        {
            let after = inner[ret_pos + 9..].trim().trim_start_matches('=').trim();
            let val = after
                .trim_start_matches('\'')
                .split('\'')
                .next()
                .unwrap_or("");
            retention.max_age_secs = parse_duration_secs(val)?;
        }
    }

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| DdlError::internal("system clock error"))?
        .as_secs();

    let def = TopicDef {
        database_id,
        tenant_id,
        name: name.clone(),
        retention,
        owner: identity.username.clone(),
        created_at: now,
        last_sequence: 0,
        last_lsn: 0,
        last_epoch: 0,
        // Frozen by the proposer's stamp.
        modification_hlc: nodedb_types::Hlc::ZERO,
    };

    // The duplicate check runs again under the DDL preparation lock and at
    // COMMIT. A caller that loses a race gets the refusal. With IF NOT EXISTS
    // it succeeds, and the apply keeps the topic that exists.
    let duplicate = || {
        if if_not_exists {
            Ok(status("CREATE TOPIC"))
        } else {
            Err(DdlError::new(
                "42710",
                format!("topic '{name}' already exists"),
            ))
        }
    };
    let topic_exists = || {
        exists_in_block(
            &RowKey::Topic(database_id.as_u64(), tenant_id, &name),
            state
                .ep_topic_registry
                .get(database_id, tenant_id, &name)
                .is_some(),
        )
    };
    if topic_exists() {
        return duplicate();
    }

    let guard = CreateGuard::new("topic", name.clone(), {
        let name = name.clone();
        move |state| {
            Ok(!if_not_exists
                && exists_in_block(
                    &RowKey::Topic(database_id.as_u64(), tenant_id, &name),
                    state
                        .ep_topic_registry
                        .get(database_id, tenant_id, &name)
                        .is_some(),
                ))
        }
    });
    let entry = crate::control::catalog_entry::CatalogEntry::CreateTopicIfAbsent(Box::new(def));
    if propose_if_free(state, entry, guard).await? == Created::Taken {
        return duplicate();
    }

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("CREATE TOPIC {name}"),
    );

    Ok(status("CREATE TOPIC"))
}

/// Parse a human-friendly duration string into seconds.
fn parse_duration_secs(s: &str) -> Result<u64, DdlError> {
    let trimmed = s.trim();
    let lower = trimmed.to_lowercase();
    let (num_str, factor) = if let Some(h) = lower
        .strip_suffix("hours")
        .or_else(|| lower.strip_suffix("hour"))
    {
        (h.trim(), 3_600u64)
    } else if let Some(m) = lower
        .strip_suffix("minutes")
        .or_else(|| lower.strip_suffix("minute"))
    {
        (m.trim(), 60u64)
    } else if let Some(d) = lower
        .strip_suffix("days")
        .or_else(|| lower.strip_suffix("day"))
    {
        (d.trim(), 86_400u64)
    } else {
        (lower.as_str(), 1u64)
    };
    let n: u64 = num_str
        .parse()
        .map_err(|_| DdlError::new("42601", format!("invalid retention duration: '{trimmed}'")))?;
    n.checked_mul(factor).ok_or_else(|| {
        DdlError::new(
            "42601",
            format!("retention duration overflows u64 seconds: '{trimmed}'"),
        )
    })
}

#[cfg(test)]
#[path = "create_tests.rs"]
mod tests;
