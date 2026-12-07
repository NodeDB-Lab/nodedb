// SPDX-License-Identifier: BUSL-1.1

//! Data-Plane response payload decoding for the RESP surface.
//!
//! Data-Plane responses are MessagePack (`response_codec`), not JSON. Decoding
//! them with a JSON parser fails on every non-empty payload, and a decoder that
//! swallows that failure reports "no keys" / "zero" instead of the real answer.
//! Every RESP handler that needs to look inside a payload goes through here.

use crate::control::security::redaction::RedactionStore;
use crate::control::server::response_shape::redaction::{QueryRedaction, redact_envelope_row};
use crate::data::executor::response_codec::decode_payload_to_json;

/// Decode a Data-Plane payload into a JSON value.
///
/// Returns `Value::Null` for an empty or undecodable payload; callers that
/// cannot treat a decode failure as an empty result should check for `Null`
/// explicitly rather than defaulting.
pub(super) fn payload_json(payload: &[u8]) -> serde_json::Value {
    if payload.is_empty() {
        return serde_json::Value::Null;
    }
    sonic_rs::from_str(&decode_payload_to_json(payload)).unwrap_or(serde_json::Value::Null)
}

/// Extract an integer field from a Data-Plane payload.
pub(super) fn payload_field_i64(payload: &[u8], field: &str) -> Option<i64> {
    payload_json(payload).get(field)?.as_i64()
}

/// Decode a KV scan payload into its entry rows.
///
/// Shared by `KEYS`, `SCAN` and `DBSIZE`, which all read the same scan result
/// shape: a msgpack array of entry maps carrying a `key` field alongside the
/// row's stored columns.
fn scan_entries(payload: &[u8]) -> Option<Vec<serde_json::Value>> {
    match payload_json(payload) {
        serde_json::Value::Array(entries) => Some(entries),
        serde_json::Value::Null if payload.is_empty() => Some(Vec::new()),
        _ => None,
    }
}

const DEFAULT_KV_KEY_COLUMN: &str = "key";

/// Count the entries in a KV scan payload without parsing row values.
///
/// For `DBSIZE`, which reports only how many rows the collection holds. An
/// empty slice encodes zero rows; non-array payloads return `None`.
pub(super) fn scan_row_count(payload: &[u8]) -> Option<usize> {
    if payload.is_empty() {
        return Some(0);
    }
    nodedb_query::msgpack_scan::array_header(payload, 0).map(|(count, _)| count)
}

/// Decode a KV scan payload into its keys, with this command's column
/// redaction applied to each entry row first.
///
/// Raw `SET` rows may carry only `key` and `value` rather than the
/// collection's declared primary-key column name (`pk_col`). Copying `key`
/// into `pk_col` before calling [`redact_envelope_row`] ensures a redaction
/// rule on `pk_col` rewrites those rows identically to shaped SQL rows.
/// An entry whose key a rule nulls out has nothing left to list and is
/// dropped.
pub(super) fn redacted_scan_keys(
    payload: &[u8],
    redaction: Option<&QueryRedaction>,
    store: &RedactionStore,
    pk_col: &str,
) -> Option<Vec<Vec<u8>>> {
    let mut entries = scan_entries(payload)?;
    for entry in &mut entries {
        if pk_col != DEFAULT_KV_KEY_COLUMN
            && let serde_json::Value::Object(map) = entry
            && !map.contains_key(pk_col)
            && let Some(raw_key) = map.get(DEFAULT_KV_KEY_COLUMN).cloned()
        {
            map.insert(pk_col.to_string(), raw_key);
        }
        // KV entries are flat field maps.
        redact_envelope_row(
            redaction,
            store,
            crate::data::executor::response_codec::RowContext::Flat,
            entry,
        );
    }
    let read_literal_key = pk_col != DEFAULT_KV_KEY_COLUMN
        && redaction.is_some_and(|resolved| {
            !resolved.field_has_rule(store, pk_col)
                && resolved.field_has_rule(store, DEFAULT_KV_KEY_COLUMN)
        });
    let extract_field = if read_literal_key {
        DEFAULT_KV_KEY_COLUMN
    } else {
        pk_col
    };
    Some(
        entries
            .iter()
            .filter_map(|entry| match entry.get(extract_field)? {
                serde_json::Value::String(s) => Some(s.as_bytes().to_vec()),
                serde_json::Value::Number(n) => Some(n.to_string().into_bytes()),
                serde_json::Value::Null => None,
                _ => None,
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use nodedb_types::{DatabaseId, TenantId, Value};

    use crate::control::security::auth_context::AuthContext;
    use crate::control::security::redaction::{RedactionMode, RedactionPolicy, RedactionRule};

    use super::*;

    fn role_redaction(collection: &str, role: &str) -> QueryRedaction {
        use crate::control::security::identity::{
            AuthMethod, AuthenticatedIdentity, DatabaseSet, Role,
        };
        let parsed_role = match role {
            "readwrite" => Role::ReadWrite,
            "readonly" => Role::ReadOnly,
            other => Role::Custom(other.into()),
        };
        let ident = AuthenticatedIdentity::new_regular(
            1,
            "tester",
            TenantId::new(1),
            AuthMethod::Trust,
            vec![parsed_role],
            None,
            DatabaseSet::All,
        );
        let auth = AuthContext::from_identity(&ident, "test".into());
        QueryRedaction::for_collections(
            TenantId::new(1),
            &auth,
            vec![(String::new(), collection.to_string())],
        )
    }

    fn policy(collection: &str, role: &str, field: &str, mode: RedactionMode) -> RedactionPolicy {
        RedactionPolicy {
            name: format!("{collection}_{role}_{field}"),
            tenant_id: 1,
            collection: collection.into(),
            display_collection: collection.into(),
            for_role: role.into(),
            rules: vec![RedactionRule {
                field: field.into(),
                mode,
            }],
        }
    }

    #[test]
    fn redacted_scan_keys_masks_raw_set_row_under_declared_pk() {
        let payload = nodedb_types::value_to_msgpack(&Value::Array(vec![Value::Object(
            [
                ("key".to_string(), Value::String("alice@secret".into())),
                ("value".to_string(), Value::String("v1".into())),
            ]
            .into_iter()
            .collect(),
        )]))
        .expect("encode scan payload");

        let store = RedactionStore::new();
        store.create_policy(policy(
            "accounts",
            "readwrite",
            "email",
            RedactionMode::Mask("***".into()),
        ));
        let redaction = role_redaction("accounts", "readwrite");

        let keys = redacted_scan_keys(&payload, Some(&redaction), &store, "email")
            .expect("decode scan keys");
        assert_eq!(keys, vec![b"***".to_vec()]);
    }

    #[test]
    fn redacted_scan_keys_honors_literal_key_rule_and_drops_nulled_keys() {
        let payload = nodedb_types::value_to_msgpack(&Value::Array(vec![Value::Object(
            [
                ("key".to_string(), Value::String("alice@secret".into())),
                ("email".to_string(), Value::String("alice@secret".into())),
                ("note".to_string(), Value::String("n1".into())),
            ]
            .into_iter()
            .collect(),
        )]))
        .expect("encode scan payload");

        let store = RedactionStore::new();
        store.create_policy(policy(
            "accounts",
            "readwrite",
            "key",
            RedactionMode::Mask("[redacted]".into()),
        ));
        let redaction = role_redaction("accounts", "readwrite");
        let keys = redacted_scan_keys(&payload, Some(&redaction), &store, "email")
            .expect("decode scan keys");
        assert_eq!(keys, vec![b"[redacted]".to_vec()]);

        let store_null = RedactionStore::new();
        store_null.create_policy(policy(
            "accounts",
            "readwrite",
            "email",
            RedactionMode::Null,
        ));
        let dropped = redacted_scan_keys(&payload, Some(&redaction), &store_null, "email")
            .expect("decode scan keys");
        assert!(dropped.is_empty());
        let _ = DatabaseId::DEFAULT;
    }

    #[test]
    fn scan_row_count_reads_msgpack_array_header() {
        assert_eq!(scan_row_count(&[]), Some(0));

        let empty = nodedb_types::value_to_msgpack(&Value::Array(vec![])).expect("encode empty");
        assert_eq!(scan_row_count(&empty), Some(0));

        let three = nodedb_types::value_to_msgpack(&Value::Array(vec![
            Value::Object(
                [("key".into(), Value::String("a".into()))]
                    .into_iter()
                    .collect(),
            ),
            Value::Object(
                [("key".into(), Value::String("b".into()))]
                    .into_iter()
                    .collect(),
            ),
            Value::Object(
                [("key".into(), Value::String("c".into()))]
                    .into_iter()
                    .collect(),
            ),
        ]))
        .expect("encode three");
        assert_eq!(scan_row_count(&three), Some(3));

        assert_eq!(scan_row_count(b"not-msgpack-array"), None);
    }
}
