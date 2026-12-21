// SPDX-License-Identifier: BUSL-1.1

//! Designated timestamp column auto-detection.
//!
//! Three-tier heuristic:
//! 1. Column type is DateTime/Timestamp → use it
//! 2. Column name matches common patterns → use it
//! 3. Column is i64 and values look epoch-like → weak signal, warn user
//!
//! Monotonicity is NOT required (O3 ingest is explicitly supported).

use super::columnar_memtable::ColumnType;

/// Result of timestamp column detection.
#[derive(Debug, PartialEq)]
pub enum TsDetection {
    /// Found by type (strongest signal).
    ByType {
        column_index: usize,
        column_name: String,
    },
    /// Found by name pattern (strong signal).
    ByName {
        column_index: usize,
        column_name: String,
    },
    /// Found by value heuristic (weak signal — warn user).
    ByValueHeuristic {
        column_index: usize,
        column_name: String,
    },
    /// No timestamp column detected.
    NotFound,
}

impl TsDetection {
    pub fn column_index(&self) -> Option<usize> {
        match self {
            Self::ByType { column_index, .. }
            | Self::ByName { column_index, .. }
            | Self::ByValueHeuristic { column_index, .. } => Some(*column_index),
            Self::NotFound => None,
        }
    }

    pub fn is_weak(&self) -> bool {
        matches!(self, Self::ByValueHeuristic { .. })
    }
}

/// Common timestamp column name patterns (case-insensitive).
const TS_NAME_PATTERNS: &[&str] = &[
    "ts",
    "timestamp",
    "time",
    "created_at",
    "event_time",
    "event_timestamp",
    "occurred_at",
    "recorded_at",
    "ingested_at",
    "date",
    "datetime",
];

/// Detect the designated timestamp column from a schema.
pub fn detect_timestamp(
    columns: &[(String, ColumnType)],
    sample_values: Option<&[i64]>,
) -> TsDetection {
    // Tier 1: Column type is Timestamp.
    for (i, (name, ty)) in columns.iter().enumerate() {
        if ty.is_time() {
            return TsDetection::ByType {
                column_index: i,
                column_name: name.clone(),
            };
        }
    }

    // Tier 2: Column name matches common patterns.
    for (i, (name, _ty)) in columns.iter().enumerate() {
        let lower = name.to_lowercase();
        if TS_NAME_PATTERNS.contains(&lower.as_str()) {
            return TsDetection::ByName {
                column_index: i,
                column_name: name.clone(),
            };
        }
    }

    // Tier 3: First i64 column with epoch-like values.
    if let Some(values) = sample_values {
        for (i, (name, ty)) in columns.iter().enumerate() {
            if *ty == ColumnType::Int64 && looks_epoch_like(values) {
                return TsDetection::ByValueHeuristic {
                    column_index: i,
                    column_name: name.clone(),
                };
            }
        }
    }

    TsDetection::NotFound
}

/// Check if a sample of i64 values look like epoch timestamps.
///
/// Heuristic: at least 80% of values fall within a reasonable epoch range
/// (2000-01-01 to 2100-01-01 in seconds, milliseconds, microseconds, or nanoseconds).
fn looks_epoch_like(values: &[i64]) -> bool {
    if values.is_empty() {
        return false;
    }

    // Epoch ranges for different resolutions.
    let ranges: &[(i64, i64)] = &[
        (946_684_800, 4_102_444_800),                         // seconds
        (946_684_800_000, 4_102_444_800_000),                 // milliseconds
        (946_684_800_000_000, 4_102_444_800_000_000),         // microseconds
        (946_684_800_000_000_000, 4_102_444_800_000_000_000), // nanoseconds
    ];

    let threshold = (values.len() * 4) / 5; // 80%
    for &(min, max) in ranges {
        let matches = values.iter().filter(|&&v| v >= min && v <= max).count();
        if matches >= threshold {
            return true;
        }
    }
    false
}

#[cfg(test)]
#[path = "ts_detect_tests.rs"]
mod tests;
