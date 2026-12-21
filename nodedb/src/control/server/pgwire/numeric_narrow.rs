// SPDX-License-Identifier: BUSL-1.1

//! Guards for narrowing a stored numeric cell to the width its column
//! advertises on the wire.
//!
//! nodedb stores every integer as a full `i64` and every float as a full
//! `f64`; the declared width (`SMALLINT`, `REAL`, …) lives only in the
//! `RowDescription` OID and, under the binary result format, in the number of
//! bytes transmitted. Narrowing therefore happens at encode time, in every
//! pgwire encoder — and a narrowing that silently changes the value is
//! indistinguishable from a correct one at the far end. These helpers are the
//! single place that decides which narrowings are value-preserving, so no
//! encoder can disagree with another.
//!
//! The two families fail differently, and the difference is deliberate:
//!
//! * **Integers wrap.** A value outside the declared width has no faithful
//!   encoding at all, so it is a hard error — and, because that is unusable as
//!   a last line of defence, writes are range-checked up front
//!   (`nodedb_sql::planner::dml_helpers::check_declared_int_ranges`).
//! * **Floats round.** `1.1` read back from a `REAL` column as `1.10000002` is
//!   exactly what PostgreSQL does, so rounding is never an error here. The
//!   single non-value-preserving case is overflow: a finite `f64` beyond
//!   `f32`'s range narrows to an infinity, replacing a real number with
//!   `Infinity` and signalling nothing — writes are range-checked for exactly
//!   this case up front
//!   (`nodedb_sql::planner::dml_helpers::check_declared_float_ranges`).

use nodedb_types::columnar::{FloatWidth, IntWidth};
use pgwire::error::PgWireResult;

/// Range-check an integer cell against the width its column advertises, before
/// it is narrowed for transmission.
///
/// `Ok(n)` guarantees `n` fits `width`, so the caller's narrowing cast is
/// lossless by construction.
///
/// An out-of-range value is a hard error rather than a truncation: the
/// column's `RowDescription` already told the client to read two or four
/// bytes, so no encoding of the true value is available here, and a wrapped
/// one is undetectable at the far end. SQLSTATE `22003`
/// (`numeric_value_out_of_range`) is what PostgreSQL raises for the same
/// condition, so drivers already classify it as a data error.
///
/// Writes through SQL are range-checked at plan time
/// (`nodedb_sql::planner::dml_helpers::check_declared_int_ranges`), which
/// makes this unreachable for data nodedb accepted itself. It still has to
/// exist: rows written before a column's width was declared, and rows
/// arriving over non-SQL ingest paths, are not covered by that check.
pub(in crate::control::server::pgwire) fn checked_narrow(
    n: i64,
    width: IntWidth,
) -> PgWireResult<i64> {
    if width.contains(n) {
        return Ok(n);
    }
    Err(out_of_range(format!(
        "value {n} is out of range for type {}",
        width.pg_type_name()
    )))
}

/// Narrow a float cell to the `f32` a `real` column transmits, refusing the
/// one narrowing that is not value-preserving.
///
/// This is deliberately *not* the float mirror of [`checked_narrow`]'s range
/// constraint — see the module docs. Rounding is correct and never an error;
/// only a finite `f64` overflowing to infinity is refused, under the same
/// SQLSTATE `22003` PostgreSQL raises for the identical conversion. A source
/// value that is *already* infinite or NaN passes through untouched: those are
/// representable in both widths and are not an overflow.
///
/// Writes through SQL are range-checked at plan time
/// (`nodedb_sql::planner::dml_helpers::check_declared_float_ranges`), which
/// makes this unreachable for data nodedb accepted itself. It still has to
/// exist, layered underneath rather than replaced by it: rows written before a
/// column's width was declared, and rows arriving over non-SQL ingest paths,
/// are not covered by that check.
pub(in crate::control::server::pgwire) fn checked_narrow_f32(f: f64) -> PgWireResult<f32> {
    let narrowed = f as f32;
    if f.is_finite() && !narrowed.is_finite() {
        return Err(out_of_range(format!(
            "value {f} is out of range for type {}",
            FloatWidth::F32.pg_type_name()
        )));
    }
    Ok(narrowed)
}

/// A pgwire `22003` (`numeric_value_out_of_range`) error — the SQLSTATE
/// PostgreSQL raises when a value cannot be represented in the type its column
/// advertises. Shared by both guards so they surface identically to a driver.
fn out_of_range(message: String) -> pgwire::error::PgWireError {
    pgwire::error::PgWireError::UserError(Box::new(pgwire::error::ErrorInfo::new(
        "ERROR".into(),
        "22003".into(),
        message,
    )))
}

#[cfg(test)]
#[path = "numeric_narrow_tests.rs"]
mod tests;
