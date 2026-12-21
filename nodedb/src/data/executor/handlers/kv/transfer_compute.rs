// SPDX-License-Identifier: BUSL-1.1

//! Pure value computation for the atomic `Transfer` op (fungible balance
//! move), shared by the autocommit handler (`transfer.rs`) and the
//! in-transaction staging handler (`stage_kv_transfer.rs`) so a staged
//! value and its COMMIT-time durable replay are always computed by the
//! exact same code — mirrors the `nodedb_physical::kv_atomic::compute` / `stage_kv_atomic`
//! split for `Incr`/`Cas`/etc.
//!
//! A `DECIMAL` field moves by exact decimal arithmetic. Every other field
//! moves by float arithmetic.

use std::collections::HashMap;
use std::fmt;

use nodedb_physical::physical_plan::{DeclaredColumn, TransferAmount};
use nodedb_query::msgpack_scan::{KvBodyShape, kv_body_shape, kv_body_to_row, row_to_kv_body};
use nodedb_types::Value;
use nodedb_types::columnar::ColumnType;
use rust_decimal::Decimal;

use crate::data::executor::strict_format::coerce_declared_row;

/// Failure modes of [`compute_transfer`], translated to `ErrorCode` at each
/// call site (the live handler and the staging handler render slightly
/// different `ErrorCode` variants around the same detail message).
#[derive(Debug)]
pub(in crate::data::executor) enum TransferError {
    TypeMismatch(String),
    InsufficientBalance {
        have: TransferNumber,
        need: TransferNumber,
    },
    /// A computed balance breaks a declared column rule of the collection,
    /// such as a `SMALLINT` range or a `DECIMAL(p,s)` precision. An exact
    /// sum past the `Decimal` range is refused the same way.
    Declared(crate::Error),
}

/// A balance or amount of a transfer, in the arithmetic its field uses.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(in crate::data::executor) enum TransferNumber {
    Float(f64),
    Decimal(Decimal),
}

impl TransferNumber {
    /// The response form: a float is a JSON number, a decimal its exact
    /// text.
    pub(in crate::data::executor) fn to_json(self) -> serde_json::Value {
        match self {
            Self::Float(f) => serde_json::json!(f),
            Self::Decimal(d) => serde_json::Value::String(d.to_string()),
        }
    }
}

impl fmt::Display for TransferNumber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Float(v) => write!(f, "{v}"),
            Self::Decimal(d) => write!(f, "{d}"),
        }
    }
}

/// The two updated document bodies and post-transfer balances for a
/// `Transfer` op, computed from BASE ∪ OVERLAY current values.
#[derive(Debug)]
pub(in crate::data::executor) struct TransferComputation {
    pub new_source: Vec<u8>,
    pub new_dest: Vec<u8>,
    /// The amount moved, in the field's arithmetic.
    pub amount: TransferNumber,
    /// The stored balances. A decimal balance is the value its declared
    /// column fitted.
    pub source_balance_after: TransferNumber,
    pub dest_balance_after: TransferNumber,
}

/// Compute the read-validate-write outcome of an atomic fungible transfer.
///
/// `dest_bytes` is `None` when the destination key does not exist under
/// BASE ∪ OVERLAY -- a fresh document is created holding just `field`. A
/// destination that exists but lacks `field` starts from 0. Either side
/// holding a bare value (the single-`value` SQL form, RESP `SET`) or a
/// non-numeric `field` is a type mismatch, never silently treated as 0.
///
/// A `DECIMAL` field moves by exact decimal arithmetic: the planner sent a
/// decimal amount, or the collection declares the field `DECIMAL`. The
/// balance check is exact, and the results are stored as decimal text.
///
/// Both rows then meet the collection's `declared` numeric columns, so a
/// balance past a declared width refuses the whole transfer. A `DECIMAL(p,s)`
/// balance rounds to `s` digits, half away from zero.
pub(in crate::data::executor) fn compute_transfer(
    source_bytes: &[u8],
    dest_bytes: Option<&[u8]>,
    field: &str,
    amount: TransferAmount,
    declared: &[DeclaredColumn],
) -> Result<TransferComputation, TransferError> {
    let mut source = map_row(source_bytes, "source")?;
    // Each side re-encodes in the shape it was read in, so a native row keeps
    // its typed columns. A fresh destination takes the source's shape.
    let source_shape = kv_body_shape(source_bytes);
    let dest_shape = dest_bytes
        .filter(|bytes| !bytes.is_empty())
        .map_or(source_shape, kv_body_shape);
    let Moved {
        mut dest,
        amount,
        source_after,
        dest_after,
    } = if moves_decimal(declared, field, amount) {
        move_decimal(&mut source, dest_bytes, field, amount)?
    } else {
        move_float(&mut source, dest_bytes, field, amount.to_f64())?
    };
    coerce_declared_row(&mut source, declared).map_err(TransferError::Declared)?;
    coerce_declared_row(&mut dest, declared).map_err(TransferError::Declared)?;

    Ok(TransferComputation {
        source_balance_after: fitted(&source, field, source_after),
        dest_balance_after: fitted(&dest, field, dest_after),
        new_source: encode_map(source, source_shape, "source")?,
        new_dest: encode_map(dest, dest_shape, "destination")?,
        amount,
    })
}

/// The destination row and the balances one arithmetic computed.
struct Moved {
    dest: HashMap<String, Value>,
    amount: TransferNumber,
    source_after: TransferNumber,
    dest_after: TransferNumber,
}

/// Whether `field` moves by exact decimal arithmetic.
fn moves_decimal(declared: &[DeclaredColumn], field: &str, amount: TransferAmount) -> bool {
    matches!(amount, TransferAmount::Decimal(_))
        || declared
            .iter()
            .any(|c| c.name == field && matches!(c.column_type, ColumnType::Decimal(_)))
}

/// Move `amount` by float arithmetic. A whole result stays an integer.
fn move_float(
    source: &mut HashMap<String, Value>,
    dest_bytes: Option<&[u8]>,
    field: &str,
    amount: f64,
) -> Result<Moved, TransferError> {
    let source_balance = float_field(source, field)?.ok_or_else(|| missing(field))?;
    if source_balance < amount {
        return Err(TransferError::InsufficientBalance {
            have: TransferNumber::Float(source_balance),
            need: TransferNumber::Float(amount),
        });
    }
    let mut dest = dest_row(dest_bytes)?;
    let dest_balance = float_field(&dest, field)?.unwrap_or(0.0);

    let source_after = source_balance - amount;
    let dest_after = dest_balance + amount;
    source.insert(field.to_string(), numeric_value(source_after));
    dest.insert(field.to_string(), numeric_value(dest_after));
    Ok(Moved {
        dest,
        amount: TransferNumber::Float(amount),
        source_after: TransferNumber::Float(source_after),
        dest_after: TransferNumber::Float(dest_after),
    })
}

/// Move `amount` by exact decimal arithmetic. Both results are stored as
/// decimal text, the form a decimal column stores.
fn move_decimal(
    source: &mut HashMap<String, Value>,
    dest_bytes: Option<&[u8]>,
    field: &str,
    amount: TransferAmount,
) -> Result<Moved, TransferError> {
    let amount = amount.to_decimal().ok_or_else(|| {
        out_of_range(format!(
            "TRANSFER amount {amount} is out of range for DECIMAL field '{field}'"
        ))
    })?;
    let source_balance = decimal_field(source, field)?.ok_or_else(|| missing(field))?;
    if source_balance < amount {
        return Err(TransferError::InsufficientBalance {
            have: TransferNumber::Decimal(source_balance),
            need: TransferNumber::Decimal(amount),
        });
    }
    let mut dest = dest_row(dest_bytes)?;
    let dest_balance = decimal_field(&dest, field)?.unwrap_or(Decimal::ZERO);

    let source_after = source_balance.checked_sub(amount).ok_or_else(|| {
        out_of_range(format!(
            "field '{field}': {source_balance} - {amount} is out of the DECIMAL range"
        ))
    })?;
    let dest_after = dest_balance.checked_add(amount).ok_or_else(|| {
        out_of_range(format!(
            "field '{field}': {dest_balance} + {amount} is out of the DECIMAL range"
        ))
    })?;
    source.insert(field.to_string(), Value::Decimal(source_after));
    dest.insert(field.to_string(), Value::Decimal(dest_after));
    Ok(Moved {
        dest,
        amount: TransferNumber::Decimal(amount),
        source_after: TransferNumber::Decimal(source_after),
        dest_after: TransferNumber::Decimal(dest_after),
    })
}

/// The stored balance of `field` once the declared rule fitted it. A float
/// balance is the computed value. A decimal balance is read back, so the
/// answer shows the rounding its typmod applied.
fn fitted(row: &HashMap<String, Value>, field: &str, computed: TransferNumber) -> TransferNumber {
    let TransferNumber::Decimal(_) = computed else {
        return computed;
    };
    match row.get(field) {
        Some(Value::String(text)) => text
            .trim()
            .parse()
            .map_or(computed, TransferNumber::Decimal),
        Some(Value::Decimal(d)) => TransferNumber::Decimal(*d),
        _ => computed,
    }
}

/// The SQLSTATE `22003` refusal of an exact balance.
fn out_of_range(detail: String) -> TransferError {
    TransferError::Declared(crate::Error::NumericValueOutOfRange { detail })
}

/// The refusal of a source row that holds no number in `field`.
fn missing(field: &str) -> TransferError {
    TransferError::TypeMismatch(format!("field '{field}' is not numeric or missing"))
}

/// The destination row: empty when the key is absent.
fn dest_row(dest_bytes: Option<&[u8]>) -> Result<HashMap<String, Value>, TransferError> {
    match dest_bytes.filter(|b| !b.is_empty()) {
        None => Ok(HashMap::with_capacity(1)),
        Some(bytes) => map_row(bytes, "destination"),
    }
}

/// Decode a KV body as the typed-column map a transfer operates on.
fn map_row(bytes: &[u8], side: &str) -> Result<HashMap<String, Value>, TransferError> {
    let (row, shape) = kv_body_to_row(bytes)
        .map_err(|e| TransferError::TypeMismatch(format!("{side} body: {e}")))?;
    if shape == KvBodyShape::Raw {
        return Err(TransferError::TypeMismatch(format!(
            "{side} holds a bare value, not a hash"
        )));
    }
    match row {
        Value::Object(map) => Ok(map),
        other => Err(TransferError::TypeMismatch(format!(
            "{side} body is {}, not an object",
            other.type_name()
        ))),
    }
}

/// `field` as f64: `Ok(None)` when absent, a type mismatch when present but
/// not numeric.
fn float_field(map: &HashMap<String, Value>, field: &str) -> Result<Option<f64>, TransferError> {
    match map.get(field) {
        None => Ok(None),
        Some(Value::Float(f)) => Ok(Some(*f)),
        Some(Value::Integer(i)) => Ok(Some(*i as f64)),
        Some(other) => Err(TransferError::TypeMismatch(format!(
            "field '{field}' is {}, not numeric",
            other.type_name()
        ))),
    }
}

/// `field` as an exact decimal: `Ok(None)` when absent, a type mismatch
/// when present but not a number. A decimal column stores its value as
/// text. A float converts through its shortest round-trip text.
fn decimal_field(
    map: &HashMap<String, Value>,
    field: &str,
) -> Result<Option<Decimal>, TransferError> {
    let parsed = match map.get(field) {
        None => return Ok(None),
        Some(Value::Decimal(d)) => Some(*d),
        Some(Value::Integer(i)) => Some(Decimal::from(*i)),
        Some(Value::Float(f)) => f.to_string().parse().ok(),
        Some(Value::String(text)) => text.trim().parse().ok(),
        Some(other) => {
            return Err(TransferError::TypeMismatch(format!(
                "field '{field}' is {}, not numeric",
                other.type_name()
            )));
        }
    };
    parsed.map(Some).ok_or_else(|| {
        TransferError::TypeMismatch(format!("field '{field}' does not hold a DECIMAL value"))
    })
}

/// A whole-number balance stays an integer on disk; anything else is a float.
fn numeric_value(v: f64) -> Value {
    if v.fract() == 0.0 && v >= i64::MIN as f64 && v <= i64::MAX as f64 {
        Value::Integer(v as i64)
    } else {
        Value::Float(v)
    }
}

fn encode_map(
    map: HashMap<String, Value>,
    shape: KvBodyShape,
    side: &str,
) -> Result<Vec<u8>, TransferError> {
    row_to_kv_body(&Value::Object(map), shape)
        .map_err(|e| TransferError::TypeMismatch(format!("serialize {side}: {e}")))
}

/// Extract a numeric field from a MessagePack-encoded KV value.
#[cfg(test)]
pub(in crate::data::executor) fn extract_numeric_field(value: &[u8], field: &str) -> Option<f64> {
    let (row, _) = kv_body_to_row(value).ok()?;
    match row.get(field)? {
        Value::Float(f) => Some(*f),
        Value::Integer(i) => Some(*i as f64),
        _ => None,
    }
}

#[cfg(test)]
#[path = "transfer_compute_tests.rs"]
mod tests;
