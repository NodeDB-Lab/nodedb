// SPDX-License-Identifier: BUSL-1.1

//! Canonical key normalization for RESP commands targeting KV collections
//! with a declared numeric or UUID primary key.
//!
//! SQL writes and looks up numeric KV keys through `canonical_decimal_key_text`
//! (`1`, `1.0`, `1.00`, `-0.00` all map to `"1"` / `"0"`) and UUID KV keys
//! through lowercase hyphenated `canonical_uuid`. When a RESP session selects
//! a KV collection whose declared primary key is numeric (`Int64`, `Float64`,
//! `Decimal`) or `Uuid`, RESP commands normalize key spellings through the
//! same rule before surrogate assignment and engine dispatch. Collections with
//! text, binary, timestamp, or undeclared keys keep raw key bytes verbatim.

use nodedb_types::{CollectionType, ColumnType, DatabaseId, QualifiedCollection};
use rust_decimal::Decimal;

use crate::control::state::SharedState;

use super::session::RespSession;

#[derive(Clone, Copy)]
enum KvKeyKind {
    Raw,
    Numeric,
    Uuid,
}

/// Primary-key normalization kind for `session.collection`.
///
/// Before `AUTH`, `session.identity` is `None`; skip catalog lookup so
/// unauthenticated callers cannot probe collection metadata.
fn kv_primary_key_kind(state: &SharedState, session: &RespSession) -> crate::Result<KvKeyKind> {
    if session.identity.is_none() {
        return Ok(KvKeyKind::Raw);
    }
    let bare = QualifiedCollection::bare_of_stored(&session.collection);
    let stored = state.credentials.catalog().get_collection(
        DatabaseId::DEFAULT,
        session.tenant_id.as_u64(),
        bare,
    )?;
    Ok(match stored.as_ref().map(|c| &c.collection_type) {
        Some(CollectionType::KeyValue(config)) => match config.primary_key_column() {
            Some(col)
                if matches!(
                    col.column_type,
                    ColumnType::Int64 | ColumnType::Float64 | ColumnType::Decimal(_)
                ) =>
            {
                KvKeyKind::Numeric
            }
            Some(col) if matches!(col.column_type, ColumnType::Uuid) => KvKeyKind::Uuid,
            _ => KvKeyKind::Raw,
        },
        _ => KvKeyKind::Raw,
    })
}

/// Normalize one numeric RESP key to canonical decimal key text bytes.
///
/// Non-UTF-8 keys, keys containing ASCII whitespace or underscores, and keys
/// that do not parse as a decimal number keep their raw bytes unchanged.
fn canonical_numeric_key_bytes(key: &[u8]) -> Vec<u8> {
    let Ok(text) = std::str::from_utf8(key) else {
        return key.to_vec();
    };
    if text.is_empty() || text.bytes().any(|b| b.is_ascii_whitespace() || b == b'_') {
        return key.to_vec();
    }
    let parsed = if text.contains(['e', 'E']) {
        Decimal::from_scientific(text).ok()
    } else {
        text.parse::<Decimal>().ok()
    };
    match parsed {
        Some(d) => nodedb_types::canonical_decimal_key_text(d).into_bytes(),
        None => key.to_vec(),
    }
}

/// Normalize one UUID RESP key to lowercase hyphenated UTF-8 bytes.
fn canonical_uuid_key_bytes(key: &[u8]) -> Vec<u8> {
    let Ok(text) = std::str::from_utf8(key) else {
        return key.to_vec();
    };
    if text.is_empty() || text.bytes().any(|b| b.is_ascii_whitespace()) {
        return key.to_vec();
    }
    match nodedb_types::id_gen::canonical_uuid(text) {
        Some(uuid) => uuid.into_bytes(),
        None => key.to_vec(),
    }
}

fn normalize_for_kind(kind: KvKeyKind, key: &[u8]) -> Vec<u8> {
    match kind {
        KvKeyKind::Raw => key.to_vec(),
        KvKeyKind::Numeric => canonical_numeric_key_bytes(key),
        KvKeyKind::Uuid => canonical_uuid_key_bytes(key),
    }
}

/// Normalize one RESP key for `session.collection`.
pub(super) fn normalize_resp_key(
    state: &SharedState,
    session: &RespSession,
    key: &[u8],
) -> crate::Result<Vec<u8>> {
    let kind = kv_primary_key_kind(state, session)?;
    Ok(normalize_for_kind(kind, key))
}

/// Normalize a batch of RESP keys for `session.collection` with one catalog
/// lookup.
pub(super) fn normalize_resp_keys(
    state: &SharedState,
    session: &RespSession,
    keys: &[Vec<u8>],
) -> crate::Result<Vec<Vec<u8>>> {
    let kind = kv_primary_key_kind(state, session)?;
    Ok(keys.iter().map(|k| normalize_for_kind(kind, k)).collect())
}

/// Normalize a UTF-8 RESP member/key string for `session.collection`.
pub(super) fn normalize_resp_key_str(
    state: &SharedState,
    session: &RespSession,
    key: &str,
) -> crate::Result<String> {
    let kind = kv_primary_key_kind(state, session)?;
    let bytes = normalize_for_kind(kind, key.as_bytes());
    Ok(String::from_utf8(bytes).unwrap_or_else(|_| key.to_string()))
}

#[cfg(test)]
mod tests {
    use super::{canonical_numeric_key_bytes, canonical_uuid_key_bytes};

    #[test]
    fn equal_numeric_resp_keys_share_one_byte_key() {
        for (raw, expected) in [
            (&b"1"[..], &b"1"[..]),
            (b"1.0", b"1"),
            (b"1.00", b"1"),
            (b"01", b"1"),
            (b"+1", b"1"),
            (b"0", b"0"),
            (b"0.00", b"0"),
            (b"-0", b"0"),
            (b"-0.00", b"0"),
            (b"1.50", b"1.5"),
            (b"1e2", b"100"),
            (b"1.50e-1", b"0.15"),
        ] {
            assert_eq!(
                canonical_numeric_key_bytes(raw),
                expected,
                "{}",
                String::from_utf8_lossy(raw)
            );
        }
    }

    #[test]
    fn non_numeric_and_malformed_resp_keys_stay_verbatim() {
        for raw in [&b""[..], b"abc", b" 1", b"1 ", b"1_000", &[0xff, 0xfe]] {
            assert_eq!(canonical_numeric_key_bytes(raw), raw);
        }
    }

    #[test]
    fn uuid_resp_keys_normalize_to_lowercase_hyphenated() {
        let canonical = b"550e8400-e29b-41d4-a716-446655440000";
        for raw in [
            &b"550E8400-E29B-41D4-A716-446655440000"[..],
            b"550e8400e29b41d4a716446655440000",
            b"{550E8400-E29B-41D4-A716-446655440000}",
        ] {
            assert_eq!(canonical_uuid_key_bytes(raw), canonical);
        }
        assert_eq!(canonical_uuid_key_bytes(b"not-a-uuid"), b"not-a-uuid");
    }
}
