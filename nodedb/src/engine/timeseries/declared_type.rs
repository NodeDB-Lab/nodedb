// SPDX-License-Identifier: BUSL-1.1

//! The memtable storage type a declared timeseries column takes.
//!
//! The Data Plane types every declared column with this rule, and the
//! `ALTER ... ADD COLUMN` gate types an added column with it too, so the
//! gate checks the backfill against the type the memtable stores.

use nodedb_types::InstantKind;

use super::columnar_memtable::{ColumnType, TimeKind, TsDecimalTypmod};

/// The declared type keyword that makes a timeseries column a series
/// dimension.
const SYMBOL_KEYWORD: &str = "SYMBOL";

/// Whether the declared type text names the `SYMBOL` keyword. Modifiers
/// after the keyword, such as `NOT NULL`, do not change the answer.
pub fn declares_symbol(declared_type: &str) -> bool {
    declared_type
        .split(|c: char| c.is_whitespace() || c == '(' || c == ',')
        .find(|token| !token.is_empty())
        .is_some_and(|token| token.eq_ignore_ascii_case(SYMBOL_KEYWORD))
}

/// Map a declared SQL type onto the memtable's storage type.
///
/// The designated time key is always a memtable `Timestamp` column. Its
/// kind comes from the declared type: `TIMESTAMP` and `TIMESTAMPTZ` are
/// instants, while a `BIGINT` time key (or any other spelling) is `Millis`.
/// The engine-assigned system-time column is `Millis` too.
///
/// A `SYMBOL` column is a series dimension. `TEXT`, `VARCHAR`, `STRING` and
/// every other string-shaped type is a text field, never part of the series
/// key.
pub fn memtable_column_type(declared_type: &str, is_time_key: bool) -> ColumnType {
    use nodedb_types::columnar::ColumnType as DeclaredType;

    match DeclaredType::from_declared_type(declared_type) {
        Some(DeclaredType::Timestamp) => {
            ColumnType::Timestamp(TimeKind::Instant(InstantKind::Naive))
        }
        Some(DeclaredType::Timestamptz) => {
            ColumnType::Timestamp(TimeKind::Instant(InstantKind::Utc))
        }
        Some(DeclaredType::SystemTimestamp) => ColumnType::Timestamp(TimeKind::Millis),
        _ if is_time_key => ColumnType::Timestamp(TimeKind::Millis),
        _ if declares_symbol(declared_type) => ColumnType::Symbol,
        Some(DeclaredType::Int64) => ColumnType::Int64,
        Some(DeclaredType::Float64) => ColumnType::Float64,
        // DECIMAL stores the exact decimal, UUID its 16 bytes, BOOLEAN a
        // bool. None of them rounds through a float or a string.
        Some(DeclaredType::Decimal(typmod)) => ColumnType::Decimal(typmod.map(TsDecimalTypmod::of)),
        Some(DeclaredType::Uuid) => ColumnType::Uuid,
        Some(DeclaredType::Bool) => ColumnType::Bool,
        // Everything else (TEXT, JSON, and any type the memtable cannot
        // represent natively) is a text field.
        _ => ColumnType::Text,
    }
}
