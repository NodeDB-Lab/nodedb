// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `CREATE CHANGE STREAM` DDL handler.
//!
//! The WITH-clause parsing, `ChangeStreamDef` build, `propose_and_apply`,
//! webhook / kafka task startup, and the `audit_record` call run here.
//! The result is the protocol-neutral [`DdlResult`] / [`DdlError`].
//!
//! Syntax:
//! ```sql
//! CREATE CHANGE STREAM <name> ON <collection|*>
//!   [WITH (FORMAT = 'json'|'msgpack', INCLUDE = 'INSERT,UPDATE,DELETE')]
//! ```

use crate::control::catalog_entry::incarnation::RowKey;
use crate::control::catalog_overlay::exists_in_block;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::server::shared::session::create_guard::CreateGuard;
use crate::control::state::SharedState;
use crate::event::cdc::stream_def::{
    ChangeStreamDef, CompactionConfig, LateDataPolicy, OpFilter, RetentionConfig, StreamFormat,
};
use crate::event::kafka::KafkaDeliveryConfig;
use crate::event::kafka::config::KafkaFormat;
use crate::event::webhook::WebhookConfig;
use crate::types::DatabaseId;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{require_tenant_admin, status};
use super::super::create_propose::{Created, propose_if_free};

/// Handle `CREATE CHANGE STREAM <name> ON <collection> [WITH (...)]`
///
/// `with_clause_raw` is the raw text inside the outer `WITH (...)` parens, or empty.
pub async fn create_change_stream(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
    collection: &str,
    with_clause_raw: &str,
    if_not_exists: bool,
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "create change streams")?;

    let tenant_id = identity.tenant_id.as_u64();

    // The check runs again under the DDL preparation lock, so two concurrent
    // creates of one stream cannot both commit. A catalog-read fault stops the
    // create: it must not pass as "no stream".
    let duplicate = || DdlError::new("42710", format!("change stream '{name}' already exists"));
    let guard = CreateGuard::new("change stream", name, {
        let name = name.to_string();
        move |state| {
            let committed = state
                .credentials
                .catalog()
                .get_change_stream(database_id, tenant_id, &name)
                .map_err(|e| DdlError::from_error(&e))?
                .is_some();
            Ok(exists_in_block(
                &RowKey::ChangeStream(database_id.as_u64(), tenant_id, &name),
                committed,
            ))
        }
    });
    if guard.taken(state)? {
        if if_not_exists {
            return Ok(status("CREATE CHANGE STREAM"));
        }
        return Err(duplicate());
    }

    if state.event_plane_budget.should_reject_new_streams() {
        return Err(DdlError::new(
            "53000",
            "Event Plane memory budget exceeded — cannot create new change streams. \
             Existing streams continue with reduced retention.",
        ));
    }

    // Parse WITH clause options.
    let kv_pairs: Vec<(String, String)> = if with_clause_raw.is_empty() {
        Vec::new()
    } else {
        extract_key_value_pairs(with_clause_raw)
    };

    let mut op_filter = OpFilter::all();
    let mut format = StreamFormat::Json;
    let mut compaction = CompactionConfig::default();
    let mut webhook = WebhookConfig::default();
    let mut late_data = LateDataPolicy::default();

    if kv_pairs.iter().filter(|(key, _)| key == "DELIVERY").count() > 1 {
        return Err(DdlError::new("42601", "DELIVERY is set more than once"));
    }
    let to_kafka = kv_pairs
        .iter()
        .any(|(key, val)| key == "DELIVERY" && val.eq_ignore_ascii_case("kafka"));

    for (key, val) in &kv_pairs {
        match key.as_str() {
            // Kafka delivery reads this option as its own format.
            "FORMAT" if to_kafka => {
                if KafkaFormat::from_str_opt(val).is_none() {
                    return Err(bad_option(key, val, "'json' or 'avro' with Kafka delivery"));
                }
            }
            "FORMAT" => match StreamFormat::from_str_opt(val) {
                Some(f) => format = f,
                None => return Err(bad_option(key, val, "'json' or 'msgpack'")),
            },
            "INCLUDE" => op_filter = parse_include(val)?,
            "COMPACTION" if val.eq_ignore_ascii_case("key") => {
                compaction.enabled = true;
            }
            "COMPACTION" => return Err(bad_option(key, val, "'key'")),
            "DELIVERY" if to_kafka || val.eq_ignore_ascii_case("webhook") => {}
            "DELIVERY" => return Err(bad_option(key, val, "'webhook' or 'kafka'")),
            "TRANSACTIONAL" if !matches!(val.to_ascii_lowercase().as_str(), "true" | "false") => {
                return Err(bad_option(key, val, "'true' or 'false'"));
            }
            "KEY" if !val.is_empty() => {
                compaction.key_field = val.clone();
                compaction.enabled = true;
            }
            "URL" if !val.is_empty() => {
                webhook.url = val.clone();
            }
            "RETRY" => {
                webhook.max_retries = val
                    .parse()
                    .map_err(|_| bad_option(key, val, "a non-negative integer"))?;
            }
            "TIMEOUT" => {
                webhook.timeout_secs = val
                    .strip_suffix('s')
                    .unwrap_or(val)
                    .parse()
                    .map_err(|_| bad_option(key, val, "whole seconds, such as '5s'"))?;
            }
            "LATE_DATA" => {
                late_data = LateDataPolicy::from_str_opt(val)
                    .ok_or_else(|| bad_option(key, val, "'ALLOW', 'DROP' or 'RECOMPUTE'"))?;
            }
            _ => {}
        }
    }

    let kafka = match KafkaDeliveryConfig::from_with_params(&kv_pairs) {
        Some(config) => config,
        None if to_kafka => {
            return Err(DdlError::new(
                "42601",
                "DELIVERY = 'kafka' requires BROKERS and TOPIC",
            ));
        }
        None => KafkaDeliveryConfig::default(),
    };

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| DdlError::internal("system clock before UNIX epoch"))?
        .as_secs();

    // Capture the creating principal's roles onto the subscription record.
    // The webhook and Kafka delivery tasks this stream can own run on the
    // Event Plane, where no request identity exists and none can be resolved
    // across the Data→Event bus, so the scope their column redaction is keyed
    // on has to be resolved here and carried by the definition itself.
    let subscriber_roles =
        RequestAuthScope::for_database(identity, state.auth_stores(), database_id)?
            .auth()
            .roles
            .clone();

    let def = ChangeStreamDef {
        database_id,
        tenant_id,
        name: name.to_string(),
        collection: collection.to_string(),
        op_filter,
        format,
        retention: RetentionConfig::default(),
        compaction,
        webhook,
        late_data,
        kafka,
        owner: identity.username.clone(),
        created_at: now,
        subscriber_roles,
        modification_hlc: nodedb_types::Hlc::ZERO,
    };

    let has_webhook = def.webhook.is_configured();
    let webhook_config = def.webhook.clone();
    let kafka_config = def.kafka.clone();

    if has_webhook || kafka_config.enabled {
        enforce_sink_create_policy_gate(state, identity, database_id, collection).await?;
    }

    let entry = crate::control::catalog_entry::CatalogEntry::PutChangeStream(Box::new(def));
    let Created::Proposed(outcome) = propose_if_free(state, entry, guard).await? else {
        if if_not_exists {
            return Ok(status("CREATE CHANGE STREAM"));
        }
        return Err(duplicate());
    };

    // Inside a block no stream exists yet, and one of the same name can still
    // be live. The managers' reconcilers start the tasks once COMMIT registers
    // the stream.
    let live = outcome.is_replicated();
    if live && has_webhook {
        state
            .webhook_manager
            .start_task(database_id, tenant_id, name, webhook_config);
    }
    if live && kafka_config.enabled {
        state
            .kafka_manager
            .start(database_id, tenant_id, name, kafka_config);
    }

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("CREATE CHANGE STREAM {name} ON {collection}"),
    );

    Ok(status("CREATE CHANGE STREAM"))
}

/// Refuse creating a change stream with an external webhook or Kafka sink over
/// a source protected by a read RLS policy or permission tree (`0A000`), and
/// refuse wildcard `*` sinks when any read policy or permission tree exists in
/// the tenant.
async fn enforce_sink_create_policy_gate(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    collection: &str,
) -> Result<(), DdlError> {
    if collection == "*" {
        let tenant_id = identity.tenant_id.as_u64();
        let has_read_policy = state
            .rls
            .all_policies_for_tenant(tenant_id)
            .iter()
            .any(|policy| {
                policy.enabled
                    && policy.compiled_predicate.is_some()
                    && matches!(
                        policy.policy_type,
                        crate::control::security::rls::PolicyType::Read
                            | crate::control::security::rls::PolicyType::All
                    )
            });
        if has_read_policy {
            return Err(DdlError::new(
                "0A000",
                "wildcard '*' webhook/Kafka change stream cannot be created while a read RLS \
                 policy exists in the tenant",
            ));
        }

        let has_tree = {
            let cache =
                crate::control::security::auth_fence::permission_view(state, identity.tenant_id)
                    .await
                    .map_err(|e| DdlError::from_error(&e))?;
            cache.has_tree_defs_for_tenant(tenant_id)
        };
        if has_tree {
            return Err(DdlError::new(
                "0A000",
                "wildcard '*' webhook/Kafka change stream cannot be created while a permission \
                 tree exists in the tenant",
            ));
        }
        return Ok(());
    }

    let gate = super::super::read_gate::CollectionReadGate::open(
        state,
        identity,
        database_id,
        collection,
    )?;
    gate.refuse_if_read_policy(collection, "a webhook/Kafka change stream")?;
    gate.refuse_if_permission_tree(collection, "a webhook/Kafka change stream")
        .await
}

/// Extract all `KEY = VALUE` pairs from a WITH clause inner string.
fn extract_key_value_pairs(inner: &str) -> Vec<(String, String)> {
    let mut result = Vec::new();
    let mut pairs = Vec::new();
    let mut current = String::new();
    let mut in_quote = false;
    for ch in inner.chars() {
        if ch == '\'' && !in_quote {
            in_quote = true;
            current.push(ch);
        } else if ch == '\'' && in_quote {
            in_quote = false;
            current.push(ch);
        } else if ch == ',' && !in_quote {
            pairs.push(std::mem::take(&mut current));
        } else {
            current.push(ch);
        }
    }
    if !current.is_empty() {
        pairs.push(current);
    }
    for pair in pairs {
        let pair = pair.trim().to_string();
        if let Some((key, value)) = pair.split_once('=') {
            let key = key.trim().to_uppercase();
            let value = value
                .trim()
                .trim_matches('\'')
                .trim_matches('"')
                .to_string();
            result.push((key, value));
        }
    }
    result
}

/// The refusal of an option value the stream cannot use.
fn bad_option(name: &str, value: &str, expected: &str) -> DdlError {
    DdlError::new(
        "42601",
        format!("invalid {name} value '{value}'; expected {expected}"),
    )
}

/// The operations `INCLUDE` names. An unknown word is refused: ignored, it
/// leaves the stream without the events its author asked for.
fn parse_include(value: &str) -> Result<OpFilter, DdlError> {
    let mut filter = OpFilter {
        insert: false,
        update: false,
        delete: false,
    };
    for op in value.split(',') {
        match op.trim().to_uppercase().as_str() {
            "INSERT" => filter.insert = true,
            "UPDATE" => filter.update = true,
            "DELETE" => filter.delete = true,
            _ => {
                return Err(bad_option(
                    "INCLUDE",
                    value,
                    "a list of INSERT, UPDATE and DELETE",
                ));
            }
        }
    }
    Ok(filter)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn include_refuses_an_unknown_operation() {
        let Ok(filter) = parse_include("insert, DELETE") else {
            panic!("two known operations");
        };
        assert!(filter.insert && !filter.update && filter.delete);
        for value in ["INSRT", "INSERT,", ""] {
            let Err(error) = parse_include(value) else {
                panic!("'{value}' names no operation");
            };
            assert_eq!(error.sqlstate, "42601");
        }
    }
}
