// SPDX-License-Identifier: BUSL-1.1

//! Key-alias redaction helpers shared across KV read surfaces whose rows carry a
//! primary key outside a regular DataFusion projection (`TOPK`, `RANGE`,
//! `WEIGHTED_PICK`, sorted-index native opcodes).

use std::collections::BTreeMap;

use nodedb_types::{CollectionKey, CollectionType, DatabaseId, TenantId, Value};
use serde_json::{Map, Value as JsonValue};

use crate::control::security::redaction::RedactionStore;
use crate::control::state::SharedState;

use super::QueryRedaction;

const DEFAULT_KV_KEY_COLUMN: &str = "key";

/// Resolve a KV collection's declared primary-key column name when it differs
/// from `"key"`.
pub fn kv_declared_pk_column(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    collection: &str,
) -> Option<String> {
    let bare = CollectionKey::from_relation_name(database_id, collection)
        .ok()?
        .name()
        .to_owned();
    let stored = state
        .credentials
        .catalog()
        .get_collection(database_id, tenant_id.as_u64(), &bare)
        .ok()??;
    let schema_pk = match &stored.collection_type {
        CollectionType::KeyValue(config) => config
            .schema
            .columns
            .iter()
            .find(|c| c.primary_key)
            .map(|c| c.name.as_str()),
        _ => None,
    };
    schema_pk
        .or_else(|| stored.single_declared_key())
        .filter(|pk| *pk != DEFAULT_KV_KEY_COLUMN)
        .map(str::to_owned)
}

/// First key-column name (`"key"` or `declared_pk`) covered by a redaction
/// rule for this query context.
pub fn kv_key_redacted_column(
    store: &RedactionStore,
    redaction: &QueryRedaction,
    declared_pk: Option<&str>,
) -> Option<String> {
    if redaction.field_has_rule(store, DEFAULT_KV_KEY_COLUMN) {
        return Some(DEFAULT_KV_KEY_COLUMN.to_owned());
    }
    declared_pk
        .filter(|pk| *pk != DEFAULT_KV_KEY_COLUMN && redaction.field_has_rule(store, pk))
        .map(str::to_owned)
}

/// Apply key-column redaction (`Mask`, `Partial`, `Hash`, `Null`) to a JSON
/// key string, returning `JsonValue::Null` under a `Null` rule.
pub fn redact_kv_key_json(
    store: &RedactionStore,
    redaction: &QueryRedaction,
    key: &str,
    declared_pk: Option<&str>,
) -> JsonValue {
    let Some(field) = kv_key_redacted_column(store, redaction, declared_pk) else {
        return JsonValue::String(key.to_owned());
    };
    let rctx = redaction.ctx(store);
    let mut row = Map::with_capacity(1);
    row.insert(field.clone(), JsonValue::String(key.to_owned()));
    rctx.store
        .apply_flat_row(rctx.tenant_id, rctx.roles, rctx.collections, &mut row);
    row.remove(&field).unwrap_or(JsonValue::Null)
}

/// Apply key-column redaction (`Mask`, `Partial`, `Hash`, `Null`) to a typed
/// key `Value`, returning `Value::Null` under a `Null` rule.
pub fn redact_kv_key_value(
    store: &RedactionStore,
    redaction: &QueryRedaction,
    raw: Value,
    declared_pk: Option<&str>,
) -> Value {
    let Some(field) = kv_key_redacted_column(store, redaction, declared_pk) else {
        return raw;
    };
    let rctx = redaction.ctx(store);
    let mut row = BTreeMap::from([(field.clone(), raw)]);
    rctx.store
        .apply_flat_row_typed(rctx.tenant_id, rctx.roles, rctx.collections, &mut row);
    row.remove(&field).unwrap_or(Value::Null)
}
