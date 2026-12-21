// SPDX-License-Identifier: BUSL-1.1

//! The valid-time errors of a write into the crate error.

use nodedb_physical::physical_plan::{EmptyValidTime, ValidTimeRowMissing};
use nodedb_sql::valid_time::ValidTimeWriteError;

use crate::Error;

/// A write refused for how it sets valid time or system time. The planner
/// and every ingest that skips it raise the same refusal.
impl From<ValidTimeWriteError> for Error {
    fn from(fault: ValidTimeWriteError) -> Self {
        let detail = fault.to_string();
        match fault {
            // A value of a kind that is not a time: `42804`.
            ValidTimeWriteError::NotATime { .. } | ValidTimeWriteError::ClauseNotATime { .. } => {
                Self::DatatypeMismatch { detail }
            }
            // A string that spells no instant: `22007`.
            ValidTimeWriteError::BadTimeString { .. }
            | ValidTimeWriteError::ClauseBadTimeString { .. } => {
                Self::InvalidDatetimeFormat { detail }
            }
            // Bounds that leave no instant inside the interval: `22000`.
            ValidTimeWriteError::EmptyInterval { .. }
            | ValidTimeWriteError::ClauseEmptyInterval { .. } => Self::DataException { detail },
            // A target or statement form that writes no valid time: `0A000`.
            ValidTimeWriteError::UnsupportedTarget { .. }
            | ValidTimeWriteError::TemporalClause { .. } => Self::FeatureNotSupported { detail },
            // A column the write must not name, or a bound it must pair.
            ValidTimeWriteError::SystemColumn { .. }
            | ValidTimeWriteError::NotBitemporal { .. }
            | ValidTimeWriteError::UntilWithoutFrom { .. }
            | ValidTimeWriteError::ClauseUntilWithoutFrom { .. } => Self::BadRequest { detail },
            // A plan whose intervals do not line up with its rows.
            ValidTimeWriteError::IntervalCountMismatch { .. } => Self::PlanError { detail },
        }
    }
}

/// A write whose valid interval holds no instant: SQLSTATE `22000`.
impl From<EmptyValidTime> for Error {
    fn from(e: EmptyValidTime) -> Self {
        Self::DataException {
            detail: e.to_string(),
        }
    }
}

/// A page whose valid intervals do not line up with its rows. The plan that
/// built the page is malformed.
impl From<ValidTimeRowMissing> for Error {
    fn from(e: ValidTimeRowMissing) -> Self {
        Self::PlanError {
            detail: e.to_string(),
        }
    }
}

#[cfg(test)]
#[path = "error_from_valid_time_tests.rs"]
mod tests;
