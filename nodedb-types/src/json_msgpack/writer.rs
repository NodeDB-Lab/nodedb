// SPDX-License-Identifier: Apache-2.0

//! Msgpack serialization for `serde_json::Value` and `nodedb_types::Value`.
//!
//! `Value::DateTime` and `Value::NaiveDateTime` are written as the instant
//! ext (`fixext8`, see `instant_ext`). `Decimal` is the decimal ext
//! (`fixext16`, type 5, see `scalar_ext`), except a `Decimal` that holds a
//! `u64` above `i64::MAX`, which is a `uint64`. `Duration` is a string, and
//! `Geometry` the geometry ext. `Vector` is a float64 array, `ArrayCell` a
//! map, and `Range` / `Record` are `nil`.

use zerompk::Write;

use super::instant_ext::InstantKind;
use super::json_value::JsonValue;

/// Serialize a `serde_json::Value` to MessagePack bytes.
#[inline]
pub fn json_to_msgpack(value: &serde_json::Value) -> zerompk::Result<Vec<u8>> {
    zerompk::to_msgpack_vec(&JsonValue(value.clone()))
}

/// Serialize a `serde_json::Value` to MessagePack bytes, returning an empty
/// msgpack map (`0x80`) on failure.
///
/// Suitable for filter evaluation where an empty map causes all field
/// predicates to pass vacuously. Callers that need error propagation
/// should use [`json_to_msgpack`] instead.
#[inline]
pub fn json_to_msgpack_or_empty(value: &serde_json::Value) -> Vec<u8> {
    json_to_msgpack(value).unwrap_or_else(|_| vec![0x80])
}

/// Serialize a `nodedb_types::Value` to standard MessagePack bytes.
///
/// Writes standard msgpack format (fixmap 0x80-0x8F, fixstr 0xA0-0xBF, etc.)
/// directly from `Value` — no zerompk tagged encoding.
pub fn value_to_msgpack(value: &crate::Value) -> zerompk::Result<Vec<u8>> {
    zerompk::to_msgpack_vec(&NativeRef(value))
}

/// Serialize `fields` as one standard msgpack map whose keys keep the given
/// order.
///
/// A `Value::Object` writes its keys in byte order. A row whose columns
/// must read in another fixed order is written through this.
pub fn ordered_map_to_msgpack(fields: &[(&str, &crate::Value)]) -> zerompk::Result<Vec<u8>> {
    zerompk::to_msgpack_vec(&OrderedMapRef(fields))
}

/// Serialize a `nodedb_types::Value` to plain msgpack that keeps every typed
/// scalar typed: [`value_to_msgpack`], except a UUID is the UUID ext (see
/// `scalar_ext`), at any depth.
///
/// For a single value a write applies as is, such as an `UPDATE` literal,
/// where a UUID written as text would be stored as text.
pub fn value_to_typed_msgpack(value: &crate::Value) -> zerompk::Result<Vec<u8>> {
    zerompk::to_msgpack_vec(&TypedRef(value))
}

/// Whether the plain msgpack of [`value_to_msgpack`] keeps `value`'s type
/// at every depth.
///
/// Only variants whose plain-MessagePack encoding round-trips with their
/// exact `Value` variant return `true`. Lossy variants (`Uuid`, `Ulid`,
/// `Duration`, `Set`, `Regex`, `Range`, `Record`, `ArrayCell`, `Vector`)
/// return `false` so document bodies use the native tagged encoding.
pub fn plain_msgpack_keeps_type(value: &crate::Value) -> bool {
    match value {
        crate::Value::Null
        | crate::Value::Bool(_)
        | crate::Value::Integer(_)
        | crate::Value::Float(_)
        | crate::Value::String(_)
        | crate::Value::Bytes(_)
        | crate::Value::DateTime(_)
        | crate::Value::NaiveDateTime(_)
        | crate::Value::Decimal(_)
        | crate::Value::Geometry(_) => true,
        crate::Value::Array(items) => items.iter().all(plain_msgpack_keeps_type),
        crate::Value::Object(fields) => fields.values().all(plain_msgpack_keeps_type),
        crate::Value::Uuid(_)
        | crate::Value::Ulid(_)
        | crate::Value::Duration(_)
        | crate::Value::Set(_)
        | crate::Value::Regex(_)
        | crate::Value::Range { .. }
        | crate::Value::Record { .. }
        | crate::Value::ArrayCell(_)
        | crate::Value::Vector(_) => false,
    }
}

/// The stored-body encoding of a document object: the plain msgpack map
/// when it keeps every field's type ([`plain_msgpack_keeps_type`]), else the
/// native object, which keeps a UUID typed. Every document reader decodes
/// both.
pub fn value_to_document_body(value: &crate::Value) -> zerompk::Result<Vec<u8>> {
    if plain_msgpack_keeps_type(value) {
        value_to_msgpack(value)
    } else {
        zerompk::to_msgpack_vec(value)
    }
}

/// A borrowed `Value` written in its plain msgpack form.
struct NativeRef<'a>(&'a crate::Value);

impl zerompk::ToMessagePack for NativeRef<'_> {
    fn write<W: Write>(&self, writer: &mut W) -> zerompk::Result<()> {
        write_native_value(writer, self.0)
    }
}

/// A borrowed `Value` written in plain msgpack with typed scalar exts.
struct TypedRef<'a>(&'a crate::Value);

impl zerompk::ToMessagePack for TypedRef<'_> {
    fn write<W: Write>(&self, writer: &mut W) -> zerompk::Result<()> {
        write_typed_value(writer, self.0)
    }
}

fn write_typed_value<W: Write>(writer: &mut W, value: &crate::Value) -> zerompk::Result<()> {
    match value {
        crate::Value::Uuid(_) => match super::scalar_ext::scalar_ext(value) {
            Some((ext_type, payload)) => writer.write_ext(ext_type, &payload),
            None => write_native_value(writer, value),
        },
        crate::Value::Duration(d) => {
            writer.write_ext(super::scalar_ext::EXT_DURATION, &d.micros.to_be_bytes())
        }
        crate::Value::Array(items) => {
            writer.write_array_len(items.len())?;
            items
                .iter()
                .try_for_each(|item| write_typed_value(writer, item))
        }
        crate::Value::Object(map) => {
            writer.write_map_len(map.len())?;
            for (key, item) in sorted_fields(map) {
                writer.write_string(key)?;
                write_typed_value(writer, item)?;
            }
            Ok(())
        }
        other => write_native_value(writer, other),
    }
}

/// The fields of `map` in key byte order, so two equal objects encode to
/// the same bytes at any depth.
fn sorted_fields(
    map: &std::collections::HashMap<String, crate::Value>,
) -> Vec<(&String, &crate::Value)> {
    let mut fields: Vec<_> = map.iter().collect();
    fields.sort_unstable_by(|left, right| left.0.cmp(right.0));
    fields
}

/// Borrowed key/value pairs written as one plain msgpack map, in order.
struct OrderedMapRef<'a>(&'a [(&'a str, &'a crate::Value)]);

impl zerompk::ToMessagePack for OrderedMapRef<'_> {
    fn write<W: Write>(&self, writer: &mut W) -> zerompk::Result<()> {
        writer.write_map_len(self.0.len())?;
        for (key, value) in self.0 {
            writer.write_string(key)?;
            write_native_value(writer, value)?;
        }
        Ok(())
    }
}

/// Write a `nodedb_types::Value` as standard msgpack.
///
/// `Decimal` is the decimal ext, except a `Decimal` that holds a `u64` above
/// `i64::MAX` (see [`crate::Value::decimal_as_wide_u64`]), which is a
/// `uint64`. Such a decimal is an integer literal past `i64`: as a `uint64`
/// it reads back through `Value::from_u64` to the same decimal and renders
/// as a JSON number. `Duration` is a string. `Geometry` is the geometry ext
/// (type 3). `Vector` is a float64 array, `ArrayCell` a map, and `Range` /
/// `Record` are `nil`.
pub(crate) fn write_native_value<W: Write>(
    writer: &mut W,
    value: &crate::Value,
) -> zerompk::Result<()> {
    match value {
        crate::Value::Null => writer.write_nil(),
        crate::Value::Bool(b) => writer.write_boolean(*b),
        crate::Value::Integer(i) => writer.write_i64(*i),
        crate::Value::Float(f) => writer.write_f64(*f),
        crate::Value::String(s)
        | crate::Value::Uuid(s)
        | crate::Value::Ulid(s)
        | crate::Value::Regex(s) => writer.write_string(s),
        crate::Value::Bytes(b) => writer.write_binary(b),
        crate::Value::Array(arr) | crate::Value::Set(arr) => {
            writer.write_array_len(arr.len())?;
            for v in arr {
                write_native_value(writer, v)?;
            }
            Ok(())
        }
        crate::Value::Object(map) => {
            writer.write_map_len(map.len())?;
            for (k, v) in sorted_fields(map) {
                writer.write_string(k)?;
                write_native_value(writer, v)?;
            }
            Ok(())
        }
        crate::Value::DateTime(dt) => write_instant_ext(writer, InstantKind::Utc, dt.micros),
        crate::Value::NaiveDateTime(dt) => write_instant_ext(writer, InstantKind::Naive, dt.micros),
        crate::Value::Duration(d) => writer.write_string(&d.to_pg_interval()),
        crate::Value::Decimal(d) => match crate::Value::decimal_as_wide_u64(d) {
            Some(u) => writer.write_u64(u),
            None => writer.write_ext(super::scalar_ext::EXT_DECIMAL, &d.serialize()),
        },
        crate::Value::Geometry(g) => super::geometry_ext::write_geometry_ext(writer, g),
        crate::Value::Range { .. } | crate::Value::Record { .. } => writer.write_nil(),
        crate::Value::Vector(v) => {
            // A standard msgpack array of float64 values, so pgwire clients
            // receive a plain JSON number array.
            writer.write_array_len(v.len())?;
            for f in v.iter() {
                writer.write_f64(f64::from(*f))?;
            }
            Ok(())
        }
        // ArrayCell is encoded as a `{coords:[...], attrs:[...]}` map so the
        // pgwire `msgpack_to_json_string` transcoder produces clean JSON for
        // clients reading slice/project rows. On audit-log (AS OF SYSTEM TIME
        // NULL) reads each version carries its system-time, surfaced as the
        // `_ts_system` column (mirrors the document-engine audit-log shape).
        crate::Value::ArrayCell(cell) => {
            let map_len = if cell.system_time.is_some() { 3 } else { 2 };
            writer.write_map_len(map_len)?;
            writer.write_string("coords")?;
            writer.write_array_len(cell.coords.len())?;
            for v in &cell.coords {
                write_native_value(writer, v)?;
            }
            writer.write_string("attrs")?;
            writer.write_array_len(cell.attrs.len())?;
            for v in &cell.attrs {
                write_native_value(writer, v)?;
            }
            if let Some(ts) = cell.system_time {
                writer.write_string("_ts_system")?;
                writer.write_i64(ts)?;
            }
            Ok(())
        }
    }
}

/// Write an instant as the `fixext8` ext `write_instant` produces.
fn write_instant_ext<W: Write>(
    writer: &mut W,
    kind: InstantKind,
    micros: i64,
) -> zerompk::Result<()> {
    writer.write_ext(kind.ext_type(), &micros.to_be_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_document_body_is_plain_unless_a_field_needs_the_native_object() {
        let plain = crate::Value::Object([("n".to_string(), crate::Value::Integer(1))].into());
        assert_eq!(
            value_to_document_body(&plain).expect("encode"),
            value_to_msgpack(&plain).expect("encode")
        );
        let typed = crate::Value::Object(
            [(
                "m".to_string(),
                crate::Value::Object(
                    [(
                        "u".to_string(),
                        crate::Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
                    )]
                    .into(),
                ),
            )]
            .into(),
        );
        assert!(!plain_msgpack_keeps_type(&typed));
        let body = value_to_document_body(&typed).expect("encode");
        assert_eq!(
            crate::object_msgpack::decode_object(&body).expect("decode"),
            typed
        );
    }

    /// Plain msgpack keeps a decimal typed, with its scale, and renders it
    /// as its exact text. An integer past `i64` stays a `uint64`.
    #[test]
    fn plain_msgpack_keeps_a_decimal_typed() {
        let decimal = crate::Value::Decimal("1.50".parse().expect("decimal"));
        let bytes = value_to_msgpack(&decimal).expect("encode");
        assert_eq!(
            crate::json_msgpack::value_from_msgpack(&bytes).expect("decode"),
            decimal
        );
        assert_eq!(
            crate::json_msgpack::json_from_msgpack(&bytes).expect("json"),
            serde_json::json!("1.50")
        );
        assert!(plain_msgpack_keeps_type(&decimal));
        let wide = crate::Value::from_u64(u64::MAX);
        let bytes = value_to_msgpack(&wide).expect("encode");
        assert_eq!(bytes.first(), Some(&0xCF));
    }

    #[test]
    fn typed_msgpack_reads_back_typed_and_renders_json_text() {
        let value = crate::Value::Array(vec![
            crate::Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
            crate::Value::Decimal("12.50".parse().expect("decimal")),
            crate::Value::Duration(crate::NdbDuration::from_micros(5_400_000_000)),
            crate::Value::Integer(1),
        ]);
        let bytes = value_to_typed_msgpack(&value).expect("encode");
        assert_eq!(
            crate::json_msgpack::value_from_msgpack(&bytes).expect("decode"),
            value
        );
        assert_eq!(
            crate::json_msgpack::json_from_msgpack(&bytes).expect("json"),
            serde_json::json!([
                "550e8400-e29b-41d4-a716-446655440000",
                "12.50",
                "01:30:00",
                1
            ])
        );
        assert_eq!(
            crate::json_msgpack::msgpack_to_json_string(&bytes).expect("json text"),
            r#"["550e8400-e29b-41d4-a716-446655440000","12.50","01:30:00",1]"#
        );
    }

    #[test]
    fn nested_object_keys_encode_in_byte_order() {
        let keys = ["d", "b", "e", "a", "c", "f", "h", "g"];
        let inner = |order: &[&str]| {
            crate::Value::Object(
                order
                    .iter()
                    .map(|k| (k.to_string(), crate::Value::Integer(1)))
                    .collect(),
            )
        };
        let mut reversed = keys;
        reversed.reverse();
        let one = crate::Value::Object([("m".to_string(), inner(&keys))].into());
        let two = crate::Value::Object([("m".to_string(), inner(&reversed))].into());
        assert_eq!(
            value_to_msgpack(&one).expect("encode"),
            value_to_msgpack(&two).expect("encode")
        );
        assert_eq!(
            value_to_typed_msgpack(&one).expect("encode"),
            value_to_typed_msgpack(&two).expect("encode")
        );
        let bytes = value_to_msgpack(&inner(&keys)).expect("encode");
        // fixmap of 8, then fixstr "a" first.
        assert_eq!(&bytes[..3], &[0x88, 0xa1, b'a']);
    }

    #[test]
    fn an_ordered_map_keeps_its_key_order_and_reads_back() {
        let x = crate::Value::Integer(3);
        let nir = crate::Value::Float(0.5);
        let bytes = ordered_map_to_msgpack(&[("x", &x), ("nir", &nir)]).expect("encode");
        // fixmap of 2, then fixstr "x" first.
        assert_eq!(&bytes[..3], &[0x82, 0xa1, b'x']);
        match crate::json_msgpack::value_from_msgpack(&bytes).expect("decode") {
            crate::Value::Object(map) => {
                assert_eq!(map.get("x"), Some(&x));
                assert_eq!(map.get("nir"), Some(&nir));
            }
            other => panic!("expected an object, got {other:?}"),
        }
    }

    #[test]
    fn plain_msgpack_keeps_type_rejects_every_lossy_variant() {
        let uuid = crate::Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into());
        let lossy = [
            uuid.clone(),
            crate::Value::Ulid("01ARZ3NDEKTSV4RRFFQ69G5FAV".into()),
            crate::Value::Regex("^abc$".into()),
            crate::Value::Duration(crate::NdbDuration::from_micros(5_000)),
            crate::Value::Set(vec![]),
            crate::Value::Set(vec![crate::Value::Integer(1)]),
            crate::Value::Vector(vec![1.5_f32, 2.5_f32].into()),
            crate::Value::ArrayCell(crate::ArrayCell {
                coords: vec![crate::Value::Integer(1)],
                attrs: vec![crate::Value::String("a".into())],
                system_time: None,
            }),
            crate::Value::ArrayCell(crate::ArrayCell {
                coords: vec![uuid.clone()],
                attrs: vec![],
                system_time: Some(42),
            }),
            crate::Value::Range {
                start: Some(Box::new(crate::Value::Integer(1))),
                end: Some(Box::new(crate::Value::Integer(10))),
                inclusive: true,
            },
            crate::Value::Range {
                start: Some(Box::new(uuid)),
                end: None,
                inclusive: false,
            },
            crate::Value::Record {
                table: "users".into(),
                id: "u1".into(),
            },
        ];
        for (index, v) in lossy.iter().enumerate() {
            assert!(
                !plain_msgpack_keeps_type(v),
                "lossy variant #{index} must not keep its type"
            );
            assert!(
                !plain_msgpack_keeps_type(&crate::Value::Array(vec![v.clone()])),
                "lossy variant #{index} must not keep its type inside an Array"
            );
            let obj = crate::Value::Object([("k".to_string(), v.clone())].into());
            assert!(
                !plain_msgpack_keeps_type(&obj),
                "lossy variant #{index} must not keep its type inside an Object"
            );
        }
    }

    #[test]
    fn plain_msgpack_keeps_type_accepts_every_lossless_variant() {
        let geom = crate::geometry::SridGeometry::wgs84(crate::geometry::Geometry::Point {
            coordinates: [1.0, 2.0],
        });
        let lossless = [
            crate::Value::Null,
            crate::Value::Bool(true),
            crate::Value::Integer(-42),
            crate::Value::Float(3.25),
            crate::Value::String("hello".into()),
            crate::Value::Bytes(vec![1, 2, 3]),
            crate::Value::DateTime(crate::NdbDateTime::from_micros(1_700_000_000_000_000)),
            crate::Value::NaiveDateTime(crate::NdbDateTime::from_micros(1_700_000_000_000_000)),
            crate::Value::Decimal("12.34".parse().expect("decimal")),
            crate::Value::from_u64(u64::MAX),
            crate::Value::Geometry(geom),
        ];
        for v in &lossless {
            assert!(
                plain_msgpack_keeps_type(v),
                "lossless variant must keep its type"
            );
        }
        let nested = crate::Value::Object(
            [("arr".to_string(), crate::Value::Array(lossless.to_vec()))].into(),
        );
        assert!(plain_msgpack_keeps_type(&nested));
    }

    #[test]
    fn document_body_round_trips_lossy_variants_via_native_object() {
        let doc = crate::Value::Object(
            [
                (
                    "ulid".into(),
                    crate::Value::Ulid("01ARZ3NDEKTSV4RRFFQ69G5FAV".into()),
                ),
                ("regex".into(), crate::Value::Regex("^foo.*".into())),
                (
                    "dur".into(),
                    crate::Value::Duration(crate::NdbDuration::from_micros(-250)),
                ),
                (
                    "set".into(),
                    crate::Value::Set(vec![crate::Value::Integer(7)]),
                ),
                ("empty_set".into(), crate::Value::Set(vec![])),
                (
                    "vec".into(),
                    crate::Value::Vector(vec![0.25_f32, -1.5_f32].into()),
                ),
                (
                    "cell".into(),
                    crate::Value::ArrayCell(crate::ArrayCell {
                        coords: vec![crate::Value::Integer(0)],
                        attrs: vec![crate::Value::Bool(true)],
                        system_time: Some(99),
                    }),
                ),
                (
                    "range".into(),
                    crate::Value::Range {
                        start: Some(Box::new(crate::Value::Integer(1))),
                        end: Some(Box::new(crate::Value::Integer(5))),
                        inclusive: false,
                    },
                ),
                (
                    "record".into(),
                    crate::Value::Record {
                        table: "orders".into(),
                        id: "ord_1".into(),
                    },
                ),
            ]
            .into(),
        );
        assert!(!plain_msgpack_keeps_type(&doc));
        let body = value_to_document_body(&doc).expect("encode");
        assert_eq!(
            crate::object_msgpack::decode_object(&body).expect("decode"),
            doc
        );
    }
}
