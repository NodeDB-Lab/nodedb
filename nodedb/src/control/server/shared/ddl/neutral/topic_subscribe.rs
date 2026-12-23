// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `SUBSCRIBE TO` durable-topic metadata handler.
//!
//! ```sql
//! SUBSCRIBE TO <topic> [GROUP <group>] [SINCE <seq>]
//! ```
//!
//! Topic definitions, consumer groups, and retained messages all belong to
//! the Event Plane. This statement validates those durable identities and
//! returns backlog metadata; delivery is consumed through the canonical topic
//! CDC buffer and never creates an ephemeral subscription receiver.

use std::sync::atomic::Ordering;

use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use serde_json::{Map, Value as JsonValue};

use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::identity::{AuthenticatedIdentity, Permission};
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::server::shared::authorization::authorize_collection;
use crate::control::server::shared::ddl::sql_parse::parse_ident_token;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::result::{DdlError, DdlResult};

fn err(sqlstate: &str, message: impl Into<String>) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// Columns of `subscribe_to`.
pub(crate) const SUBSCRIBE_TO_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("subscription_id", DdlColType::Text),
    ColumnSpec::new("topic", DdlColType::Text),
    ColumnSpec::new("group", DdlColType::Text),
    ColumnSpec::new("backlog", DdlColType::Text),
];

/// The consumer group and first sequence of `[GROUP <group>] [SINCE <seq>]`,
/// read from the words after the topic name. A word that is neither clause,
/// a clause without its value, and a repeated clause are refused.
fn subscribe_options(words: &[&str]) -> Result<(Option<String>, u64), DdlError> {
    let syntax = |detail: String| {
        err(
            "42601",
            format!("{detail}. Expected SUBSCRIBE TO <topic> [GROUP <group>] [SINCE <seq>]"),
        )
    };
    let mut words = words
        .iter()
        .map(|word| word.trim_end_matches(';'))
        .filter(|word| !word.is_empty());
    let mut group = None;
    let mut since = None;
    while let Some(word) = words.next() {
        if word.eq_ignore_ascii_case("GROUP") && group.is_none() {
            let name = words
                .next()
                .ok_or_else(|| syntax("GROUP needs a consumer group name".into()))?;
            group = Some(parse_ident_token(name)?);
        } else if word.eq_ignore_ascii_case("SINCE") && since.is_none() {
            let value = words
                .next()
                .ok_or_else(|| syntax("SINCE needs a sequence number".into()))?;
            since = Some(value.parse::<u64>().map_err(|_| {
                err(
                    "22023",
                    format!("SINCE must be a non-negative integer sequence, got '{value}'"),
                )
            })?);
        } else {
            return Err(syntax(format!("unexpected '{word}' in SUBSCRIBE TO")));
        }
    }
    Ok((group, since.unwrap_or(0)))
}

/// SUBSCRIBE TO <topic> [GROUP <group>] [SINCE <seq>]
pub fn subscribe_to(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    let topic_name = parse_ident_token(parts.get(2).copied().unwrap_or(""))?;
    let (group_name, since_seq) = subscribe_options(parts.get(3..).unwrap_or_default())?;

    let emitter = ArcAuditEmitter(std::sync::Arc::clone(&state.audit));
    authorize_collection(
        identity,
        database_id,
        &format!("topic:{topic_name}"),
        Permission::Read,
        &state.permissions,
        &state.roles,
        &emitter,
    )
    .map_err(crate::Error::from)
    .map_err(|error| err("42501", error.to_string()))?;

    let tenant_id = identity.tenant_id.as_u64();
    let _definition = state
        .ep_topic_registry
        .get(database_id, tenant_id, &topic_name)
        .ok_or_else(|| err("42P01", format!("topic '{topic_name}' does not exist")))?;
    let stream_name = format!("topic:{topic_name}");

    if let Some(group) = &group_name
        && state
            .group_registry
            .get(database_id, tenant_id, &stream_name, group)
            .is_none()
    {
        return Err(err(
            "42P01",
            format!("consumer group '{group}' does not exist on topic '{topic_name}'"),
        ));
    }

    // The catalog is the durable authority for SINCE. The buffer is retained
    // for delivery and can be rebuilt on startup, so it must not be treated as
    // an independent source or cause a subscription side effect here.
    let backlog = if since_seq == 0 {
        Vec::new()
    } else {
        state
            .credentials
            .catalog()
            .load_ep_topic_messages(database_id, tenant_id, &topic_name)
            .map_err(|error| DdlError::from_error_in_context("topic backlog", &error))?
            .into_iter()
            .filter(|message| message.sequence >= since_seq)
            .collect()
    };
    // Resolve the canonical buffer before reporting success. A topic with no
    // publications legitimately has no buffer yet; its persisted backlog above
    // remains authoritative.
    let _buffer = state
        .cdc_router
        .get_buffer(database_id, tenant_id, &stream_name);
    let sub_id = state.request_id_counter.fetch_add(1, Ordering::Relaxed);

    let columns = ColumnSpec::names(SUBSCRIBE_TO_COLUMNS);
    let mut row = Map::new();
    row.insert(
        "subscription_id".to_string(),
        JsonValue::String(sub_id.to_string()),
    );
    row.insert("topic".to_string(), JsonValue::String(topic_name));
    row.insert(
        "group".to_string(),
        JsonValue::String(group_name.as_deref().unwrap_or("-").to_string()),
    );
    row.insert(
        "backlog".to_string(),
        JsonValue::String(backlog.len().to_string()),
    );

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(
        columns,
        vec![row],
    ))])
}

#[cfg(test)]
#[path = "topic_subscribe_tests.rs"]
mod tests;
