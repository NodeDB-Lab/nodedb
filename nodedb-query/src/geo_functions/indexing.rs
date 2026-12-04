// SPDX-License-Identifier: Apache-2.0

//! Geohash and H3 cell encoding / decoding.

use std::collections::HashMap;

use nodedb_types::Value;
use nodedb_types::geometry::SridGeometry;

use super::helpers::{GeoEval, finite_arg};
use crate::expr::EvalError;

/// Geohash precision used when the caller does not specify one — ~1.2 km
/// cells, the conventional default for point-of-interest bucketing.
const DEFAULT_GEOHASH_PRECISION: u8 = 6;

/// H3 resolution used when the caller does not specify one — ~5 km hexes.
const DEFAULT_H3_RESOLUTION: u8 = 7;

pub(super) fn eval(canonical: &'static str, args: &[Value]) -> GeoEval {
    let result = match canonical {
        "st_geohash" | "geo_h3" => eval_encode(canonical, args),
        // Latitude first, unlike `geo_h3` — see the catalog note on why these
        // two are separate entries rather than aliases.
        "h3_latlngtocell" => eval_latlng_to_cell(canonical, args),
        "st_geohashdecode" => eval_geohash_decode(canonical, args),
        "geo_geohash_neighbors" => eval_geohash_neighbors(canonical, args),
        "h3_celltolatlng" => eval_h3_cell_to_latlng(canonical, args),
        "geo_h3_to_boundary" => eval_h3_boundary(canonical, args),
        "geo_h3_resolution" => eval_h3_resolution(canonical, args),
        _ => return None,
    };
    Some(result)
}

fn eval_encode(canonical: &'static str, args: &[Value]) -> Result<Value, EvalError> {
    let (Some(lng), Some(lat)) = (
        finite_arg(args, 0, canonical)?,
        finite_arg(args, 1, canonical)?,
    ) else {
        return Ok(Value::Null);
    };
    let default = if canonical == "st_geohash" {
        DEFAULT_GEOHASH_PRECISION
    } else {
        DEFAULT_H3_RESOLUTION
    };
    let Some(level) = precision_arg(args, 2, default, canonical)? else {
        return Ok(Value::Null);
    };
    Ok(if canonical == "st_geohash" {
        Value::String(nodedb_spatial::geohash_encode(lng, lat, level))
    } else {
        h3_cell(lng, lat, level)
    })
}

fn eval_latlng_to_cell(canonical: &'static str, args: &[Value]) -> Result<Value, EvalError> {
    let (Some(lat), Some(lng)) = (
        finite_arg(args, 0, canonical)?,
        finite_arg(args, 1, canonical)?,
    ) else {
        return Ok(Value::Null);
    };
    let Some(resolution) = precision_arg(args, 2, DEFAULT_H3_RESOLUTION, canonical)? else {
        return Ok(Value::Null);
    };
    Ok(h3_cell(lng, lat, resolution))
}

fn eval_geohash_decode(canonical: &'static str, args: &[Value]) -> Result<Value, EvalError> {
    let Some(hash) = req_text(args, 0, canonical)? else {
        return Ok(Value::Null);
    };
    Ok(match nodedb_spatial::geohash_decode(hash) {
        Some(bbox) => Value::Object(HashMap::from([
            ("min_lng".to_string(), Value::Float(bbox.min_lng)),
            ("min_lat".to_string(), Value::Float(bbox.min_lat)),
            ("max_lng".to_string(), Value::Float(bbox.max_lng)),
            ("max_lat".to_string(), Value::Float(bbox.max_lat)),
        ])),
        None => Value::Null,
    })
}

fn eval_geohash_neighbors(canonical: &'static str, args: &[Value]) -> Result<Value, EvalError> {
    let Some(hash) = req_text(args, 0, canonical)? else {
        return Ok(Value::Null);
    };
    Ok(Value::Array(
        nodedb_spatial::geohash_neighbors(hash)
            .into_iter()
            .map(|(direction, neighbor)| {
                Value::Object(HashMap::from([
                    (
                        "direction".to_string(),
                        Value::String(format!("{direction:?}")),
                    ),
                    ("hash".to_string(), Value::String(neighbor)),
                ]))
            })
            .collect(),
    ))
}

fn eval_h3_cell_to_latlng(canonical: &'static str, args: &[Value]) -> Result<Value, EvalError> {
    let Some(index) = h3_index(args, canonical)? else {
        return Ok(Value::Null);
    };
    Ok(match nodedb_spatial::h3::h3_to_center(index) {
        Some((lng, lat)) => Value::Object(HashMap::from([
            ("lat".to_string(), Value::Float(lat)),
            ("lng".to_string(), Value::Float(lng)),
        ])),
        None => Value::Null,
    })
}

fn eval_h3_boundary(canonical: &'static str, args: &[Value]) -> Result<Value, EvalError> {
    let Some(index) = h3_index(args, canonical)? else {
        return Ok(Value::Null);
    };
    Ok(match nodedb_spatial::h3::h3_to_boundary(index) {
        Some(geom) => Value::Geometry(SridGeometry::wgs84(geom)),
        None => Value::Null,
    })
}

fn eval_h3_resolution(canonical: &'static str, args: &[Value]) -> Result<Value, EvalError> {
    let Some(index) = h3_index(args, canonical)? else {
        return Ok(Value::Null);
    };
    Ok(match nodedb_spatial::h3::h3_resolution(index) {
        Some(resolution) => Value::Integer(resolution as i64),
        None => Value::Null,
    })
}

fn req_text<'a>(
    args: &'a [Value],
    idx: usize,
    function: &'static str,
) -> Result<Option<&'a str>, EvalError> {
    match args.get(idx) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.as_str())),
        Some(other) => Err(EvalError::ArgumentType {
            function,
            position: idx + 1,
            expected: "text",
            got: other.type_name(),
        }),
    }
}

fn h3_cell(lng: f64, lat: f64, resolution: u8) -> Value {
    match nodedb_spatial::h3::h3_encode_string(lng, lat, resolution) {
        Some(cell) => Value::String(cell),
        None => Value::Null,
    }
}

/// Parse and validate a hex H3 cell argument. An unparseable or invalid cell
/// yields `Ok(None)` so the caller returns NULL; a non-text argument fails
/// with [`EvalError::ArgumentType`].
fn h3_index(args: &[Value], function: &'static str) -> Result<Option<u64>, EvalError> {
    let Some(text) = req_text(args, 0, function)? else {
        return Ok(None);
    };
    let Ok(index) = u64::from_str_radix(text.trim(), 16) else {
        return Ok(None);
    };
    Ok(nodedb_spatial::h3::h3_is_valid(index).then_some(index))
}

fn precision_arg(
    args: &[Value],
    idx: usize,
    default: u8,
    function: &'static str,
) -> Result<Option<u8>, EvalError> {
    match args.get(idx) {
        None => Ok(Some(default)),
        Some(Value::Null) => Ok(None),
        Some(Value::Integer(n)) => {
            u8::try_from(*n)
                .map(Some)
                .map_err(|_| EvalError::ArgumentValue {
                    function,
                    position: idx + 1,
                    reason: "precision/resolution out of range".into(),
                })
        }
        Some(other) => Err(EvalError::ArgumentType {
            function,
            position: idx + 1,
            expected: "an integer",
            got: other.type_name(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(canonical: &'static str, args: &[Value]) -> Option<Value> {
        eval(canonical, args).map(|r| r.expect("ok"))
    }

    #[test]
    fn geohash_encodes_and_decodes() {
        let args = vec![Value::Float(-122.4), Value::Float(37.8), Value::Integer(6)];
        let Some(Value::String(hash)) = run("st_geohash", &args) else {
            panic!("expected a geohash");
        };
        let decoded = run("st_geohashdecode", &[Value::String(hash)]);
        assert!(matches!(decoded, Some(Value::Object(_))));
    }

    #[test]
    fn geohash_precision_defaults_when_absent() {
        let args = vec![Value::Float(-122.4), Value::Float(37.8)];
        let Some(Value::String(hash)) = run("st_geohash", &args) else {
            panic!("expected a geohash");
        };
        assert_eq!(hash.len(), DEFAULT_GEOHASH_PRECISION as usize);
    }

    /// `geo_h3` is lng-first and `h3_latlngtocell` is lat-first; the same
    /// location expressed each way must produce the same cell.
    #[test]
    fn h3_argument_orders_describe_the_same_cell() {
        let lng_first = run(
            "geo_h3",
            &[Value::Float(-122.4), Value::Float(37.8), Value::Integer(7)],
        );
        let lat_first = run(
            "h3_latlngtocell",
            &[Value::Float(37.8), Value::Float(-122.4), Value::Integer(7)],
        );
        assert_eq!(lng_first, lat_first);
        assert!(matches!(lng_first, Some(Value::String(_))));
    }

    /// An unparseable cell must not be coerced to index 0 and answered about.
    #[test]
    fn invalid_h3_cell_yields_null() {
        let bad = vec![Value::String("not-a-cell".into())];
        assert_eq!(run("h3_celltolatlng", &bad), Some(Value::Null));
        assert_eq!(run("geo_h3_resolution", &bad), Some(Value::Null));
        assert_eq!(run("geo_h3_to_boundary", &bad), Some(Value::Null));
    }

    #[test]
    fn unknown_name_falls_through() {
        assert!(eval("st_x", &[]).is_none());
    }
}
