// SPDX-License-Identifier: Apache-2.0

//! Strict instant and duration argument parsers for datetime functions.

use crate::expr::EvalError;
use nodedb_types::{InstantKind, NdbDateTime, NdbDuration, Value};

/// Resolve an argument to a typed instant.
///
/// `Value::DateTime`/`Value::NaiveDateTime` pass through their own kind. A
/// `Value::String` that parses via [`NdbDateTime::parse`] resolves to
/// `InstantKind::Utc` when it ends in `Z`/`z` (the only zone marker
/// `NdbDateTime::parse` recognizes) and `InstantKind::Naive` otherwise.
/// Anything else, or a string that fails to parse, is `None`.
pub(super) fn instant_arg(v: &Value) -> Option<(InstantKind, NdbDateTime)> {
    if let Some(pair) = v.as_instant() {
        return Some(pair);
    }
    let s = v.as_str()?;
    let dt = NdbDateTime::parse(s)?;
    let trimmed = s.trim();
    let kind = if trimmed.ends_with('Z') || trimmed.ends_with('z') {
        InstantKind::Utc
    } else {
        InstantKind::Naive
    };
    Some((kind, dt))
}

/// Parse a required or optional instant argument strictly.
///
/// `None` and `Value::Null` produce `Ok(None)`. Typed instants and valid ISO
/// strings succeed. Unparseable strings fail with
/// [`EvalError::InvalidDatetimeFormat`], and other types fail with
/// [`EvalError::ArgumentType`].
pub(super) fn parse_instant_strict(
    v: Option<&Value>,
    function: &'static str,
    position: usize,
) -> Result<Option<(InstantKind, NdbDateTime)>, EvalError> {
    match v {
        None | Some(Value::Null) => Ok(None),
        Some(other) if other.as_instant().is_some() => Ok(other.as_instant()),
        Some(Value::String(s)) => {
            let Some(dt) = NdbDateTime::parse(s) else {
                return Err(EvalError::InvalidDatetimeFormat {
                    type_name: "timestamp",
                    text: s.clone(),
                });
            };
            let trimmed = s.trim();
            let kind = if trimmed.ends_with('Z') || trimmed.ends_with('z') {
                InstantKind::Utc
            } else {
                InstantKind::Naive
            };
            Ok(Some((kind, dt)))
        }
        Some(other) => Err(EvalError::ArgumentType {
            function,
            position,
            expected: "a timestamp",
            got: other.type_name(),
        }),
    }
}

/// Parse a required or optional duration argument strictly.
pub(super) fn req_duration_arg(
    args: &[Value],
    idx: usize,
    function: &'static str,
) -> Result<Option<NdbDuration>, EvalError> {
    match args.get(idx) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Duration(d)) => Ok(Some(*d)),
        Some(Value::String(s)) => {
            NdbDuration::parse(s)
                .map(Some)
                .ok_or_else(|| EvalError::InvalidTextRepresentation {
                    type_name: "interval",
                    text: s.clone(),
                })
        }
        Some(other) => Err(EvalError::ArgumentType {
            function,
            position: idx + 1,
            expected: "a duration",
            got: other.type_name(),
        }),
    }
}
