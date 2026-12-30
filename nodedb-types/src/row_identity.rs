// SPDX-License-Identifier: Apache-2.0

//! This module owns both encodings of a row's surrogate identity.
//!
//! [`StorageKey`] is internal: the substrate redb tables (`DOCUMENTS`,
//! `INDEXES`) use string keys, and the Document engine encodes each
//! surrogate as a fixed-width 8-character lowercase hexadecimal string
//! (e.g. `Surrogate(42)` -> `"0000002a"`). It must never reach a client.
//!
//! The format is intentionally fixed width: lexicographic ordering of the
//! hex string matches numeric ordering of the underlying surrogate, so
//! redb range scans can iterate rows in surrogate order without any
//! additional index.
//!
//! [`RowIdentity`] is what a client sees: a predicate matches it, and the
//! catalog binds it. For a minted row it is the surrogate's decimal string.
//! A row with a user-supplied or DDL-declared primary key carries a
//! different identity, the key's body value, bound via the
//! `_system.surrogate_pk{,_rev}` catalog tables.
//!
//! The two types exist so the compiler rejects passing one where the other
//! belongs. A storage key and a user-declared identity can share the same
//! 8-hex-character shape (a primary key `deadbeef` parses as a storage key),
//! so a loose `String` cannot tell them apart. `StorageKey::parse` is the
//! only place that shape gets reinterpreted as a surrogate.
//!
//! The identity rule INSERT applies lives here too, so both planes derive a
//! stored row's identity the same way: [`DEFAULT_IDENTITY_COLUMN`],
//! [`extract_pk_value`], [`value_to_pk_string`], and
//! [`RowIdentity::of_stored_row`].
use crate::{Surrogate, Value};

/// The column that carries a row's identity when the DDL declares no
/// `PRIMARY KEY`. INSERT and every stored-row identity derivation use it.
pub const DEFAULT_IDENTITY_COLUMN: &str = "id";

/// The system column a strict collection with no declared `PRIMARY KEY`
/// stores its row id in. The first write fills it from the row's surrogate,
/// and a copy keeps it, so the row keeps its identity under a new surrogate
/// after a clone, restore, or tenant move.
pub const ROWID_COLUMN: &str = "_rowid";

/// Prefix of a rendered key for a row with no surrogate binding, used by both
/// planes: the Data Plane's `HybridFusionKey::Headless` and the Control
/// Plane's hybrid response decoders that must recognize the same sentinel.
pub const HEADLESS_SENTINEL_PREFIX: &str = "__local_";

/// The redb key a document row is stored under.
///
/// Fixed-width lowercase hex, so lexicographic order matches surrogate order
/// and a range scan iterates rows in surrogate order with no extra index.
/// Internal: a storage key never reaches a client.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct StorageKey(Surrogate);

impl StorageKey {
    /// Wrap `surrogate` as the key it is stored under. Allocation-free: the
    /// hex text is a rendering, produced only by `Display` or `to_identity`.
    pub fn for_surrogate(surrogate: Surrogate) -> Self {
        Self(surrogate)
    }

    /// Parse a redb key back into a `StorageKey`.
    ///
    /// Returns `None` unless `key` is exactly 8 lowercase hex characters: a
    /// value that fails to parse is not a minted storage key. Allocation-free.
    pub fn parse(key: &str) -> Option<Self> {
        if key.len() != 8
            || !key
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return None;
        }
        let raw = u32::from_str_radix(key, 16).ok()?;
        Some(Self(Surrogate::new(raw)))
    }

    /// Recover the surrogate this key encodes. Infallible and free: the
    /// surrogate IS the key, not something re-derived from stored text.
    pub fn surrogate(&self) -> Surrogate {
        self.0
    }

    /// The client-visible identity of the row stored under this key.
    ///
    /// Allocates the decimal string — unavoidable, since a client never sees
    /// the hex encoding.
    pub fn to_identity(&self) -> RowIdentity {
        RowIdentity::for_surrogate(self.0)
    }
}

impl std::fmt::Display for StorageKey {
    /// The only place a surrogate becomes a storage key.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:08x}", self.0.as_u32())
    }
}

/// The identity a client sees for a row.
///
/// A minted row renders its surrogate in decimal. A row with a declared
/// `PRIMARY KEY` carries the user's own value.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct RowIdentity(String);

impl RowIdentity {
    /// The decimal identity of a minted row.
    pub fn for_surrogate(surrogate: Surrogate) -> Self {
        Self(surrogate.as_u32().to_string())
    }

    /// The identity INSERT mints for a row, applied to a stored body.
    ///
    /// The identity column is `declared_primary_key`, else
    /// [`DEFAULT_IDENTITY_COLUMN`]. A body carrying that column yields its
    /// value. A body without it yields its [`ROWID_COLUMN`] value, and a body
    /// with neither yields the decimal surrogate of `key`. A first write sets
    /// `_rowid` to that same surrogate, so the two agree until a copy moves
    /// the row to a new surrogate.
    pub fn of_stored_row(
        body: &[u8],
        declared_primary_key: Option<&str>,
        key: StorageKey,
    ) -> RowIdentity {
        match crate::decode_object(body) {
            Ok(row) => Self::of_row_value(&row, declared_primary_key, key),
            Err(_) => key.to_identity(),
        }
    }

    /// [`Self::of_stored_row`] applied to a decoded row. A row that is not
    /// an object yields the decimal surrogate of `key`. A scan that projects
    /// the identity columns returns a row this reads the same identity from.
    pub fn of_row_value(
        row: &Value,
        declared_primary_key: Option<&str>,
        key: StorageKey,
    ) -> RowIdentity {
        let column = declared_primary_key.unwrap_or(DEFAULT_IDENTITY_COLUMN);
        let Value::Object(obj) = row else {
            return key.to_identity();
        };
        obj.get(column)
            .and_then(value_to_pk_string)
            .or_else(|| obj.get(ROWID_COLUMN).and_then(value_to_pk_string))
            .map(RowIdentity::from_user_key)
            .unwrap_or_else(|| key.to_identity())
    }

    /// Wrap a declared or client-supplied key as the row's identity.
    ///
    /// The value is taken verbatim and never interpreted as a storage key
    /// or a surrogate. This is what makes it safe to call with a KV key, a
    /// user-declared primary key, or any other engine-native identifier.
    ///
    /// Takes `impl Into<String>` so an owned `String` moves in without a
    /// copy. A `&str` caller still pays one copy, which is unavoidable.
    pub fn from_user_key(key: impl Into<String>) -> Self {
        Self(key.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Consume this identity and return its inner `String` without copying.
    pub fn into_string(self) -> String {
        self.0
    }
}

impl std::fmt::Display for RowIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// The declared key among a collection's resolved primary key, or `None`.
///
/// `id` and `_rowid` name no declared key: a row keyed by either renders its
/// identity under [`DEFAULT_IDENTITY_COLUMN`]. Every other key is declared,
/// and a row's identity renders under it. Both planes apply this rule, so a
/// scan row, a filter image, and a write image name the identity alike.
pub fn declared_key(primary_key: Option<&str>) -> Option<&str> {
    primary_key.filter(|key| {
        !key.eq_ignore_ascii_case(DEFAULT_IDENTITY_COLUMN)
            && !key.eq_ignore_ascii_case(ROWID_COLUMN)
    })
}

/// Extract the stringified value of `field` from a MessagePack row body.
///
/// The body is an object: a plain map or a native object, read through
/// [`crate::ObjectView`]. Returns `None` when the body is not an object,
/// lacks `field`, or the value has no primary-key string form.
pub fn extract_pk_value(body: &[u8], field: &str) -> Option<String> {
    value_to_pk_string(&crate::ObjectView::new(body).ok()?.get(field).ok()??)
}

/// Canonical key text for a decimal value.
///
/// Equal numeric values share one text: trailing fractional zeros are
/// stripped and every zero (`0`, `0.00`, `-0.00`) renders as `"0"`.
pub fn canonical_decimal_key_text(d: rust_decimal::Decimal) -> String {
    if d.is_zero() {
        "0".to_string()
    } else {
        d.normalize().to_string()
    }
}

/// Canonical key text for a float value.
///
/// `-0.0` renders as `"0"`. Whole floats omit `.0` and Rust's `Display`
/// emits no exponent, matching [`canonical_decimal_key_text`] for equal
/// finite values.
pub fn canonical_float_key_text(f: f64) -> String {
    if f == 0.0 {
        "0".to_string()
    } else {
        f.to_string()
    }
}

/// Stringify a scalar value into its primary-key form.
///
/// Matches the `sql_value_to_string` convention of the INSERT identity
/// path, so SQL, native and sync writes of one key bind one surrogate.
/// Non-scalar values have no primary-key form and yield `None`.
pub fn value_to_pk_string(v: &Value) -> Option<String> {
    match v {
        // A ULID is its text; a UUID canonicalizes to lowercase hyphenated form.
        Value::String(s) | Value::Ulid(s) => Some(s.clone()),
        Value::Uuid(s) => Some(crate::id_gen::canonical_uuid(s).unwrap_or_else(|| s.clone())),
        Value::Integer(n) => Some(n.to_string()),
        Value::Float(f) => Some(canonical_float_key_text(*f)),
        Value::Bool(b) => Some(b.to_string()),
        Value::Decimal(d) => Some(canonical_decimal_key_text(*d)),
        Value::DateTime(dt) | Value::NaiveDateTime(dt) => Some(dt.to_iso8601()),
        Value::Bytes(b) => Some(format!("\\x{}", hex::encode(b))),
        Value::Duration(d) => Some(d.to_string()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body(fields: &[(&str, Value)]) -> Vec<u8> {
        let mut obj = std::collections::HashMap::new();
        for (name, value) in fields {
            obj.insert((*name).to_string(), value.clone());
        }
        crate::value_to_msgpack(&Value::Object(obj)).expect("encode msgpack")
    }

    #[test]
    fn of_stored_row_uses_declared_primary_key() {
        let key = StorageKey::for_surrogate(Surrogate::new(9));
        let body = body(&[
            ("id", Value::String("ignored".into())),
            ("sku", Value::Integer(42)),
        ]);
        assert_eq!(
            RowIdentity::of_stored_row(&body, Some("sku"), key).as_str(),
            "42"
        );
    }

    #[test]
    fn of_stored_row_falls_back_to_id_column() {
        let key = StorageKey::for_surrogate(Surrogate::new(9));
        let body = body(&[("id", Value::String("user-1".into()))]);
        assert_eq!(
            RowIdentity::of_stored_row(&body, None, key).as_str(),
            "user-1"
        );
    }

    #[test]
    fn of_stored_row_without_identity_column_is_decimal_surrogate() {
        let key = StorageKey::for_surrogate(Surrogate::new(9));
        let body = body(&[("name", Value::String("x".into()))]);
        assert_eq!(RowIdentity::of_stored_row(&body, None, key).as_str(), "9");
        assert_eq!(
            RowIdentity::of_stored_row(&body, Some("sku"), key).as_str(),
            "9"
        );
    }

    /// A native body names the same identity its plain form names. A UUID
    /// key is its text.
    #[test]
    fn a_native_body_names_its_identity_as_its_plain_form() {
        let key = StorageKey::for_surrogate(Surrogate::new(9));
        let uuid = "550e8400-e29b-41d4-a716-446655440000";
        let fields = [
            ("sku", Value::Uuid(uuid.into())),
            ("tags", Value::Array(vec![Value::Integer(7)])),
        ];
        let plain = body(&fields);
        let native = zerompk::to_msgpack_vec(&Value::Object(
            fields
                .iter()
                .map(|(k, v)| ((*k).to_string(), v.clone()))
                .collect(),
        ))
        .expect("encode native");
        for bytes in [&plain, &native] {
            assert_eq!(extract_pk_value(bytes, "sku").as_deref(), Some(uuid));
            assert_eq!(
                RowIdentity::of_stored_row(bytes, Some("sku"), key).as_str(),
                uuid
            );
        }
        let malformed = [0x92, 0x07, 0x81, 0xa1, b'a', 0x92, 0x63, 0x01];
        assert_eq!(extract_pk_value(&malformed, "a"), None);
    }

    #[test]
    fn value_to_pk_string_rejects_non_scalars() {
        assert_eq!(value_to_pk_string(&Value::Array(Vec::new())), None);
        assert_eq!(value_to_pk_string(&Value::Null), None);
        assert_eq!(
            value_to_pk_string(&Value::Bool(true)).as_deref(),
            Some("true")
        );
    }

    #[test]
    fn equal_numeric_values_share_one_primary_key_text() {
        let dec = |s: &str| Value::Decimal(s.parse().expect("decimal"));
        for (values, expected) in [
            (
                vec![
                    Value::Integer(1),
                    Value::Float(1.0),
                    dec("1"),
                    dec("1.0"),
                    dec("1.00"),
                ],
                "1",
            ),
            (
                vec![
                    Value::Integer(0),
                    Value::Float(0.0),
                    Value::Float(-0.0),
                    dec("0"),
                    dec("0.00"),
                    dec("-0.00"),
                ],
                "0",
            ),
            (vec![Value::Float(1.5), dec("1.5"), dec("1.50")], "1.5"),
            (vec![Value::Float(-2.5), dec("-2.50")], "-2.5"),
            (
                vec![
                    Value::Float(1e20),
                    dec("100000000000000000000"),
                    dec("100000000000000000000.00"),
                ],
                "100000000000000000000",
            ),
        ] {
            for value in values {
                assert_eq!(
                    value_to_pk_string(&value).as_deref(),
                    Some(expected),
                    "{value:?}"
                );
            }
        }
        let canonical = "550e8400-e29b-41d4-a716-446655440000";
        for spelling in [
            "550E8400-E29B-41D4-A716-446655440000",
            "550e8400e29b41d4a716446655440000",
            "{550E8400-E29B-41D4-A716-446655440000}",
        ] {
            assert_eq!(
                value_to_pk_string(&Value::Uuid(spelling.into())).as_deref(),
                Some(canonical),
                "{spelling}"
            );
        }
    }

    #[test]
    fn formats_zero_padded_lowercase() {
        assert_eq!(
            StorageKey::for_surrogate(Surrogate::new(0)).to_string(),
            "00000000"
        );
        assert_eq!(
            StorageKey::for_surrogate(Surrogate::new(42)).to_string(),
            "0000002a"
        );
        assert_eq!(
            StorageKey::for_surrogate(Surrogate::new(0xDEAD_BEEF)).to_string(),
            "deadbeef"
        );
    }

    #[test]
    fn lex_order_matches_numeric() {
        let a = StorageKey::for_surrogate(Surrogate::new(0x10)).to_string();
        let b = StorageKey::for_surrogate(Surrogate::new(0x100)).to_string();
        assert!(a < b);
    }

    #[test]
    fn parse_rejects_wrong_shape() {
        assert!(StorageKey::parse("").is_none());
        assert!(StorageKey::parse("abc").is_none());
        assert!(StorageKey::parse("DEADBEEF").is_none());
        assert!(StorageKey::parse("zzzzzzzz").is_none());
        assert!(StorageKey::parse("123456789").is_none());
    }

    #[test]
    fn parse_roundtrips_surrogate() {
        let key = StorageKey::for_surrogate(Surrogate::new(0x2a));
        let parsed = StorageKey::parse(&key.to_string()).expect("valid storage key");
        assert_eq!(parsed.surrogate(), Surrogate::new(0x2a));
    }

    #[test]
    fn to_identity_is_decimal() {
        let key = StorageKey::for_surrogate(Surrogate::new(42));
        assert_eq!(key.to_identity().as_str(), "42");
    }

    #[test]
    fn parse_none_yields_user_key_identity() {
        assert_eq!(
            StorageKey::parse("user-declared-id")
                .map(|key| key.to_identity())
                .unwrap_or_else(|| RowIdentity::from_user_key("user-declared-id"))
                .as_str(),
            "user-declared-id"
        );
    }
    /// A copied strict row keeps the identity its `_rowid` carries, not its
    /// new storage surrogate.
    #[test]
    fn of_stored_row_keeps_the_rowid_identity_under_a_new_surrogate() {
        let copied = body(&[
            ("_rowid", Value::Integer(123)),
            ("name", Value::String("a".into())),
        ]);
        let new_key = StorageKey::for_surrogate(Surrogate::new(456));
        assert_eq!(
            RowIdentity::of_stored_row(&copied, None, new_key).as_str(),
            "123"
        );
        let declared = body(&[("sku", Value::Integer(9)), ("_rowid", Value::Integer(123))]);
        assert_eq!(
            RowIdentity::of_stored_row(&declared, Some("sku"), new_key).as_str(),
            "9",
            "a declared key wins over _rowid"
        );
    }
}
