// SPDX-License-Identifier: Apache-2.0

//! Hand-rolled zerompk implementations for `Value`.
//!
//! Cannot use derive because `rust_decimal::Decimal` is an external type.
//! Format: [variant_tag: u8, ...payload fields] as a msgpack array.

use std::collections::HashMap;
use std::sync::Arc;

use zerompk::FromMessagePack;

use super::core::Value;
use crate::array_cell::ArrayCell;
use crate::datetime::{NdbDateTime, NdbDuration};
use crate::geometry::tagged::msgpack::{SRID_GEOMETRY_FIELDS, read_fields, write_fields};

/// Maximum nesting depth allowed when decoding a [`Value`] from MessagePack.
const MAX_VALUE_DEPTH: usize = 128;

impl zerompk::ToMessagePack for Value {
    fn write<W: zerompk::Write>(&self, writer: &mut W) -> zerompk::Result<()> {
        match self {
            Value::Null => {
                writer.write_array_len(1)?;
                writer.write_u8(0)
            }
            Value::Bool(b) => {
                writer.write_array_len(2)?;
                writer.write_u8(1)?;
                writer.write_boolean(*b)
            }
            Value::Integer(i) => {
                writer.write_array_len(2)?;
                writer.write_u8(2)?;
                writer.write_i64(*i)
            }
            Value::Float(f) => {
                writer.write_array_len(2)?;
                writer.write_u8(3)?;
                writer.write_f64(*f)
            }
            Value::String(s) => {
                writer.write_array_len(2)?;
                writer.write_u8(4)?;
                writer.write_string(s)
            }
            Value::Bytes(b) => {
                writer.write_array_len(2)?;
                writer.write_u8(5)?;
                writer.write_binary(b)
            }
            Value::Array(arr) => {
                writer.write_array_len(2)?;
                writer.write_u8(6)?;
                arr.write(writer)
            }
            Value::Object(map) => {
                writer.write_array_len(2)?;
                writer.write_u8(7)?;
                if map.len() <= 1 {
                    return map.write(writer);
                }
                let mut entries: Vec<_> = map.iter().collect();
                entries.sort_unstable_by(|left, right| left.0.cmp(right.0));
                writer.write_map_len(entries.len())?;
                for (key, value) in entries {
                    key.write(writer)?;
                    value.write(writer)?;
                }
                Ok(())
            }
            Value::Uuid(s) => {
                writer.write_array_len(2)?;
                writer.write_u8(8)?;
                writer.write_string(s)
            }
            Value::Ulid(s) => {
                writer.write_array_len(2)?;
                writer.write_u8(9)?;
                writer.write_string(s)
            }
            Value::DateTime(dt) => {
                writer.write_array_len(2)?;
                writer.write_u8(10)?;
                dt.write(writer)
            }
            Value::Duration(d) => {
                writer.write_array_len(2)?;
                writer.write_u8(11)?;
                d.write(writer)
            }
            Value::Decimal(d) => {
                writer.write_array_len(2)?;
                writer.write_u8(12)?;
                writer.write_binary(&d.serialize())
            }
            // `[13, srid_code_u32, geometry, z | nil, m | nil]`.
            Value::Geometry(g) => {
                writer.write_array_len(1 + SRID_GEOMETRY_FIELDS)?;
                writer.write_u8(13)?;
                write_fields(g, writer)
            }
            Value::Set(s) => {
                writer.write_array_len(2)?;
                writer.write_u8(14)?;
                s.write(writer)
            }
            Value::Regex(r) => {
                writer.write_array_len(2)?;
                writer.write_u8(15)?;
                writer.write_string(r)
            }
            Value::Range {
                start,
                end,
                inclusive,
            } => {
                writer.write_array_len(4)?;
                writer.write_u8(16)?;
                start.write(writer)?;
                end.write(writer)?;
                writer.write_boolean(*inclusive)
            }
            Value::Record { table, id } => {
                writer.write_array_len(3)?;
                writer.write_u8(17)?;
                writer.write_string(table)?;
                writer.write_string(id)
            }
            Value::ArrayCell(cell) => {
                writer.write_array_len(2)?;
                writer.write_u8(18)?;
                cell.write(writer)
            }
            Value::NaiveDateTime(dt) => {
                writer.write_array_len(2)?;
                writer.write_u8(19)?;
                dt.write(writer)
            }
            Value::Vector(v) => {
                writer.write_array_len(2)?;
                writer.write_u8(20)?;
                writer.write_binary(bytemuck::cast_slice(v.as_ref()))
            }
        }
    }
}

impl<'a> zerompk::FromMessagePack<'a> for Value {
    fn read<R: zerompk::Read<'a>>(reader: &mut R) -> zerompk::Result<Self> {
        read_value_depth(reader, 0)
    }
}

fn read_value_depth<'a, R: zerompk::Read<'a>>(
    reader: &mut R,
    depth: usize,
) -> zerompk::Result<Value> {
    if depth >= MAX_VALUE_DEPTH {
        return Err(zerompk::Error::DepthLimitExceeded {
            max: MAX_VALUE_DEPTH,
        });
    }
    let len = reader.read_array_len()?;
    if len == 0 {
        return Err(zerompk::Error::ArrayLengthMismatch {
            expected: 1,
            actual: 0,
        });
    }
    let tag = reader.read_u8()?;
    match tag {
        0 => Ok(Value::Null),
        1 => Ok(Value::Bool(reader.read_boolean()?)),
        2 => Ok(Value::Integer(reader.read_i64()?)),
        3 => Ok(Value::Float(reader.read_f64()?)),
        4 => Ok(Value::String(reader.read_string()?.into_owned())),
        5 => Ok(Value::Bytes(reader.read_binary()?.into_owned())),
        6 => Ok(Value::Array(read_value_vec(reader, depth + 1)?)),
        7 => Ok(Value::Object(read_value_map(reader, depth + 1)?)),
        8 => Ok(Value::Uuid(reader.read_string()?.into_owned())),
        9 => Ok(Value::Ulid(reader.read_string()?.into_owned())),
        10 => Ok(Value::DateTime(NdbDateTime::read(reader)?)),
        11 => Ok(Value::Duration(NdbDuration::read(reader)?)),
        12 => {
            let cow = reader.read_binary()?;
            if cow.len() != 16 {
                return Err(zerompk::Error::BufferTooSmall);
            }
            let mut buf = [0u8; 16];
            buf.copy_from_slice(&cow);
            Ok(Value::Decimal(rust_decimal::Decimal::deserialize(buf)))
        }
        13 => {
            if len != 1 + SRID_GEOMETRY_FIELDS {
                return Err(zerompk::Error::ArrayLengthMismatch {
                    expected: 1 + SRID_GEOMETRY_FIELDS,
                    actual: len,
                });
            }
            // A stored SRID is checked for syntax only.
            Ok(Value::Geometry(read_fields(reader)?))
        }
        14 => Ok(Value::Set(read_value_vec(reader, depth + 1)?)),
        15 => Ok(Value::Regex(reader.read_string()?.into_owned())),
        16 => {
            let start = read_opt_value(reader, depth + 1)?;
            let end = read_opt_value(reader, depth + 1)?;
            let inclusive = reader.read_boolean()?;
            Ok(Value::Range {
                start,
                end,
                inclusive,
            })
        }
        17 => {
            let table = reader.read_string()?.into_owned();
            let id = reader.read_string()?.into_owned();
            Ok(Value::Record { table, id })
        }
        18 => Ok(Value::ArrayCell(read_array_cell_depth(reader, depth + 1)?)),
        19 => Ok(Value::NaiveDateTime(NdbDateTime::read(reader)?)),
        20 => {
            let cow = reader.read_binary()?;
            if cow.len() % 4 != 0 {
                return Err(zerompk::Error::BufferTooSmall);
            }
            // Deserialize each f32 from its 4-byte little-endian
            // representation. This is safe for any alignment and matches
            // the byte order produced by bytemuck::cast_slice on the
            // encode side (native endian = little-endian on x86/ARM).
            let floats: Arc<[f32]> = cow
                .as_chunks::<4>()
                .0
                .iter()
                .map(|chunk| {
                    let arr = [chunk[0], chunk[1], chunk[2], chunk[3]];
                    f32::from_ne_bytes(arr)
                })
                .collect();
            Ok(Value::Vector(floats))
        }
        _ => Err(zerompk::Error::InvalidMarker(tag)),
    }
}

fn read_value_vec<'a, R: zerompk::Read<'a>>(
    reader: &mut R,
    depth: usize,
) -> zerompk::Result<Vec<Value>> {
    let len = reader.read_array_len()?;
    let mut out = Vec::with_capacity(len.min(1024));
    for _ in 0..len {
        out.push(read_value_depth(reader, depth)?);
    }
    Ok(out)
}

fn read_value_map<'a, R: zerompk::Read<'a>>(
    reader: &mut R,
    depth: usize,
) -> zerompk::Result<HashMap<String, Value>> {
    let len = reader.read_map_len()?;
    let mut map = HashMap::with_capacity(len.min(1024));
    for _ in 0..len {
        let key = String::read(reader)?;
        let value = read_value_depth(reader, depth)?;
        map.insert(key, value);
    }
    Ok(map)
}

fn read_opt_value<'a, R: zerompk::Read<'a>>(
    reader: &mut R,
    depth: usize,
) -> zerompk::Result<Option<Box<Value>>> {
    if reader.peek_marker()? == 0xc0 {
        reader.read_nil()?;
        Ok(None)
    } else {
        Ok(Some(Box::new(read_value_depth(reader, depth)?)))
    }
}

fn read_array_cell_depth<'a, R: zerompk::Read<'a>>(
    reader: &mut R,
    depth: usize,
) -> zerompk::Result<ArrayCell> {
    if depth >= MAX_VALUE_DEPTH {
        return Err(zerompk::Error::DepthLimitExceeded {
            max: MAX_VALUE_DEPTH,
        });
    }
    reader.check_array_len(3)?;
    let coords = read_value_vec(reader, depth)?;
    let attrs = read_value_vec(reader, depth)?;
    let system_time = Option::<i64>::read(reader)?;
    Ok(ArrayCell {
        coords,
        attrs,
        system_time,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::{Geometry, Ordinates, Srid, SridGeometry};

    #[test]
    fn geometry_round_trip_keeps_z_and_m() {
        let g = SridGeometry::with_ordinates(
            Srid::WGS84,
            Geometry::point(1.0, 2.0),
            Ordinates::new(Some(vec![3.0]), Some(vec![4.0])),
        )
        .unwrap();
        let value = Value::Geometry(g);
        let bytes = zerompk::to_msgpack_vec(&value).unwrap();
        let back: Value = zerompk::from_msgpack(&bytes).unwrap();
        assert_eq!(back, value);
    }

    #[test]
    fn geometry_round_trip_keeps_srid() {
        for code in [4326, 32650, 4742, 990_001, 999] {
            let srid = Srid::new(code).unwrap();
            let value = Value::Geometry(SridGeometry::new(srid, Geometry::point(1.0, 2.0)));
            let bytes = zerompk::to_msgpack_vec(&value).unwrap();
            let back: Value = zerompk::from_msgpack(&bytes).unwrap();
            assert_eq!(back, value);
        }
    }

    #[test]
    fn value_depth_boundary_succeeds_at_max_minus_one_and_fails_at_max() {
        let mut ok_val = Value::Integer(42);
        for _ in 0..(MAX_VALUE_DEPTH - 1) {
            ok_val = Value::Array(vec![ok_val]);
        }
        let ok_bytes = zerompk::to_msgpack_vec(&ok_val).unwrap();
        let decoded: Value = zerompk::from_msgpack(&ok_bytes).unwrap();
        assert_eq!(decoded, ok_val);

        let too_deep = Value::Array(vec![ok_val]);
        let bad_bytes = zerompk::to_msgpack_vec(&too_deep).unwrap();
        let err = zerompk::from_msgpack::<Value>(&bad_bytes).unwrap_err();
        assert!(matches!(
            err,
            zerompk::Error::DepthLimitExceeded {
                max: MAX_VALUE_DEPTH
            }
        ));
    }

    #[test]
    fn deeply_nested_containers_return_depth_limit_error() {
        let depth = MAX_VALUE_DEPTH + 10;

        let mut obj = Value::Null;
        for _ in 0..depth {
            obj = Value::Object(HashMap::from([("k".to_string(), obj)]));
        }
        let obj_bytes = zerompk::to_msgpack_vec(&obj).unwrap();
        assert!(matches!(
            zerompk::from_msgpack::<Value>(&obj_bytes),
            Err(zerompk::Error::DepthLimitExceeded {
                max: MAX_VALUE_DEPTH
            })
        ));

        let mut set = Value::Null;
        for _ in 0..depth {
            set = Value::Set(vec![set]);
        }
        let set_bytes = zerompk::to_msgpack_vec(&set).unwrap();
        assert!(matches!(
            zerompk::from_msgpack::<Value>(&set_bytes),
            Err(zerompk::Error::DepthLimitExceeded {
                max: MAX_VALUE_DEPTH
            })
        ));

        let mut range = Value::Integer(1);
        for _ in 0..depth {
            range = Value::Range {
                start: Some(Box::new(range)),
                end: None,
                inclusive: true,
            };
        }
        let range_bytes = zerompk::to_msgpack_vec(&range).unwrap();
        assert!(matches!(
            zerompk::from_msgpack::<Value>(&range_bytes),
            Err(zerompk::Error::DepthLimitExceeded {
                max: MAX_VALUE_DEPTH
            })
        ));

        let mut cell = Value::Integer(1);
        for _ in 0..depth {
            cell = Value::ArrayCell(ArrayCell {
                coords: vec![cell],
                attrs: Vec::new(),
                system_time: None,
            });
        }
        let cell_bytes = zerompk::to_msgpack_vec(&cell).unwrap();
        assert!(matches!(
            zerompk::from_msgpack::<Value>(&cell_bytes),
            Err(zerompk::Error::DepthLimitExceeded {
                max: MAX_VALUE_DEPTH
            })
        ));
    }
}

#[cfg(test)]
#[path = "msgpack_canonical_tests.rs"]
mod canonical_tests;
